package org.example;

import net.tomp2p.dht.PeerDHT;
import org.example.ec.BackblazeECCodec;
import org.example.ec.ECCodec;
import org.example.ec.XorECCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.stream.Collectors;

/**
 * Handles parallel chunk put/get/remove operations with simple concurrency control and retry.
 */
public class TransferManager {
    private static final Logger LOG = LoggerFactory.getLogger(TransferManager.class);

    private final PeerDHT peer;
    private final int maxRetries;
    private final Semaphore window;
    private final ExecutorService exec;
    private List<PeerDHT> placementPeers = new ArrayList<>(); // initialize empty; will default to single peer in constructor
    private Map<PeerDHT, String> peerRegions = new HashMap<>(); // peer -> region tag
    private String region = "local"; // region tag for this manager (client's region)
    private boolean replicateOnReadEnabled = true;

    private TransferManager(PeerDHT peer, int parallelism, int maxRetries) {
        this.peer = Objects.requireNonNull(peer, "peer");
        this.maxRetries = maxRetries;
        this.window = new Semaphore(parallelism);
        this.exec = Executors.newFixedThreadPool(parallelism);
        if (placementPeers.isEmpty()) placementPeers.add(peer); // default to self
    }

    /** Create with default parallelism = cores and maxRetries=3. */
    public static TransferManager create(PeerDHT peer) {
        return new TransferManager(peer, Runtime.getRuntime().availableProcessors(), 3);
    }

    /** Create with custom parallelism and retries. */
    public static TransferManager create(PeerDHT peer, int parallelism, int maxRetries) {
        return new TransferManager(peer, parallelism, maxRetries);
    }

    /** Configure list of peers used for placement (replicas & parity). */
    public TransferManager withPlacementPeers(List<PeerDHT> peers) { this.placementPeers = new ArrayList<>(peers); return this; }
    /** Configure region tag stored in metadata. */
    public TransferManager withRegion(String r) { this.region = r; return this; }
    /** Enable/disable replicate-on-read for policy control. */
    public TransferManager withReplicateOnRead(boolean enabled) { this.replicateOnReadEnabled = enabled; return this; }
    /** Provide mapping of peer -> region labels for placement and replicate-on-read decisions. */
    public TransferManager withPeerRegions(Map<PeerDHT,String> mapping) { this.peerRegions = new HashMap<>(mapping); return this; }

    private String peerRegion(PeerDHT p){ return peerRegions.getOrDefault(p, "unknown"); }

    /** PUT all chunks then store metadata; returns the stored metadata. */
    public CompletionStage<ObjectMeta> putObject(String objectKey, byte[] data) { return putObject(objectKey, data, 1, 0); }

    /**
     * PUT object with replication + optional EC (ecM parity shards). Cross-peer placement is performed.
     * When ecM>0 and ReedSolomon available, generates m parity shards; otherwise fallback to XOR (m must be 0 or 1).
     * @param objectKey key
     * @param data payload bytes
     * @param replicas replication factor (>0)
     * @param ecM number of parity shards (>=0)
     * @return future with ObjectMeta
     */
    public CompletionStage<ObjectMeta> putObject(String objectKey, byte[] data, int replicas, int ecM) {
        if (replicas < 1) throw new IllegalArgumentException("replicas must be >=1");
        if (ecM < 0) throw new IllegalArgumentException("ecM must be >=0");
        ObjectChunker chunker = ObjectChunker.defaultChunker();
        List<byte[]> dataChunks = chunker.split(data);
        int k = dataChunks.size();
        List<String> dataChunkKeys = new ArrayList<>();
        for (int i = 0; i < k; i++) dataChunkKeys.add(objectKey + "::" + i);
        List<String> parityKeys = new ArrayList<>();
        for (int p = 0; p < ecM; p++) parityKeys.add(objectKey + "::parity" + p);
        long size = data.length;
        int chunkSize = chunker.chunkSize();
        LOG.info("PUT(local-only) object={} size={} dataChunks={} replicas={} ecM={} writerRegion={}", objectKey, size, k, replicas, ecM, region);
        // Write-local strategy: restrict placement peers to current region only
        List<PeerDHT> localPeers = placementPeers.stream()
                .filter(p -> region.equals(peerRegion(p)))
                .collect(Collectors.toList());
        if (localPeers.isEmpty()) { // fallback to self if no region match
            localPeers = Collections.singletonList(peer);
            LOG.warn("No peers labeled for region '{}' -> falling back to self-only storage", region);
        }
        // Build placement using only local peers
        DHTReplicationStrategy strategy = new DHTReplicationStrategy(localPeers);
        Map<String, List<PeerDHT>> dataPlacementPeers = strategy.placePeers(dataChunkKeys, replicas);
        Map<String, List<PeerDHT>> parityPlacementPeers = strategy.placePeers(parityKeys, replicas);
        // Build placement map (region|host:port)
        Map<String, List<String>> placement = new HashMap<>();
        for (String ck : dataChunkKeys) {
            List<String> addrList = new ArrayList<>();
            for (PeerDHT p : dataPlacementPeers.getOrDefault(ck, Collections.singletonList(peer))) {
                addrList.add(peerRegion(p) + "|" + p.peerAddress().inetAddress().getHostAddress() + ":" + p.peerAddress().tcpPort());
            }
            placement.put(ck, addrList);
        }
        for (String pk : parityKeys) {
            List<String> addrList = new ArrayList<>();
            for (PeerDHT p : parityPlacementPeers.getOrDefault(pk, Collections.singletonList(peer))) {
                addrList.add(peerRegion(p) + "|" + p.peerAddress().inetAddress().getHostAddress() + ":" + p.peerAddress().tcpPort());
            }
            placement.put(pk, addrList);
        }
        // Submit writes only to local peers
        List<CompletionStage<Void>> ops = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            String baseKey = dataChunkKeys.get(i);
            byte[] payload = dataChunks.get(i);
            List<PeerDHT> targets = dataPlacementPeers.get(baseKey);
            for (int r = 0; r < replicas; r++) {
                PeerDHT tp = targets.get(r);
                String ck = replicas == 1 ? baseKey : baseKey + "::r" + r;
                ops.add(submitVoidWithRetry(() -> new DHTClient(tp).put(ck, null, payload)));
            }
        }
        ECCodec codec = selectCodec(ecM);
        List<byte[]> parityShards = codec.encode(k, ecM, dataChunks);
        for (int pi = 0; pi < parityShards.size(); pi++) {
            byte[] parity = parityShards.get(pi);
            String baseKey = parityKeys.get(pi);
            List<PeerDHT> targets = parityPlacementPeers.get(baseKey);
            for (int r = 0; r < replicas; r++) {
                PeerDHT tp = targets.get(r);
                String pk = replicas == 1 ? baseKey : baseKey + "::r" + r;
                ops.add(submitVoidWithRetry(() -> new DHTClient(tp).put(pk, null, parity)));
            }
        }
        ObjectMeta meta = new ObjectMeta.Builder()
                .objectKey(objectKey)
                .totalSize(size)
                .chunkSize(chunkSize)
                .chunkCount(k)
                .chunkKeys(dataChunkKeys)
                .replicas(replicas)
                .ec(k, ecM)
                .region(region)
                .placement(placement)
                .build();
        return allOf(ops).thenCompose(v -> new DHTClient(peer).put(metaKey(objectKey), null, meta).thenApply(x -> meta));
    }

    /** GET object with EC and replicate-on-read if current region has no replica yet. */
    public CompletionStage<byte[]> getObject(String objectKey) {
        LOG.info("GET object={} clientRegion={}", objectKey, region);
        DHTClient metaClient = new DHTClient(peer);
        return metaClient.get(metaKey(objectKey), null).thenCompose(metaObj -> {
            if (!(metaObj instanceof ObjectMeta)) return CompletableFuture.completedFuture(null);
            ObjectMeta meta = (ObjectMeta) metaObj;
            int replicas = meta.getReplicas();
            int ecM = meta.getEcM();
            int k = meta.getChunkCount();
            ECCodec codec = selectCodec(ecM);
            List<String> dataChunkKeys = meta.getChunkKeys();
            List<CompletionStage<Object>> pulls = new ArrayList<>();
            for (String dk : dataChunkKeys) {
                String primaryKey = replicas == 1 ? dk : dk + "::r0"; // fetch first replica
                pulls.add(submitObjWithRetry(() -> new DHTClient(peer).get(primaryKey, null)));
            }
            List<String> parityKeys = new ArrayList<>();
            for (int p = 0; p < ecM; p++) parityKeys.add(replicas == 1 ? objectKey + "::parity" + p : objectKey + "::parity" + p + "::r0");
            List<CompletionStage<Object>> parityPulls = new ArrayList<>();
            for (String pk : parityKeys) parityPulls.add(submitObjWithRetry(() -> new DHTClient(peer).get(pk, null)));
            CompletionStage<List<Object>> allData = allOfObjects(pulls);
            CompletionStage<List<Object>> allParity = allOfObjects(parityPulls);
            return allData.thenCombine(allParity, (dataVals, parityVals) -> {
                List<byte[]> dataParts = new ArrayList<>();
                int shardSize = 0;
                for (Object o : dataVals) {
                    if (o instanceof byte[]) { byte[] bb = (byte[]) o; shardSize = Math.max(shardSize, bb.length); dataParts.add(bb); } else dataParts.add(null);
                }
                List<byte[]> parityParts = new ArrayList<>();
                for (Object o : parityVals) if (o instanceof byte[]) { byte[] bb = (byte[]) o; shardSize = Math.max(shardSize, bb.length); parityParts.add(bb); }
                boolean needReconstruct = dataParts.stream().anyMatch(x -> x == null);
                if (ecM > 0 && needReconstruct) {
                    byte[][] shards = new byte[k + ecM][]; boolean[] present = new boolean[k + ecM];
                    for (int i = 0; i < k; i++) { byte[] d = dataParts.get(i); if (d != null) { shards[i] = d; present[i] = true; } else { shards[i] = new byte[shardSize]; } }
                    for (int i = 0; i < ecM; i++) { byte[] pbytes = parityParts.size() > i ? parityParts.get(i) : null; shards[k + i] = pbytes == null ? new byte[shardSize] : pbytes; if (pbytes != null) present[k + i] = true; }
                    boolean ok = codec.reconstructInPlace(k, ecM, shards, present, shardSize);
                    if (!ok) return null; dataParts.clear(); for (int i = 0; i < k; i++) dataParts.add(shards[i]);
                } else if (needReconstruct) { return null; }
                ObjectChunker c = ObjectChunker.withChunkSize(meta.getChunkSize());
                byte[] assembled = c.combine(dataParts);
                // Replicate-on-read: if no replica in this region, perform replication (policy-gated)
                if (replicateOnReadEnabled && !hasReplicaInRegion(meta, region)) {
                    List<PeerDHT> targets = placementPeers.stream().filter(p -> region.equals(peerRegion(p))).collect(Collectors.toList());
                    if (!targets.isEmpty()) {
                        LOG.info("replicate-on-read triggered object={} to region={} peers={} version={} ->", objectKey, region, targets.size(), meta.getVersion());
                        replicateToRegion(objectKey, region, targets).toCompletableFuture().join();
                    }
                }
                return assembled;
            });
        });
    }

    private boolean hasReplicaInRegion(ObjectMeta meta, String targetRegion) {
        if (meta.getPlacement().isEmpty()) return false;
        String anyKey = meta.getChunkKeys().isEmpty() ? null : meta.getChunkKeys().get(0);
        if (anyKey == null) return false;
        List<String> placements = meta.getPlacement().get(anyKey);
        if (placements == null) return false;
        for (String s : placements) {
            int idx = s.indexOf('|');
            if (idx > 0 && s.substring(0, idx).equals(targetRegion)) return true;
        }
        return false;
    }

    /** Replicate existing object to a new region: copy primary replicas to target peers and update metadata. */
    public CompletionStage<ObjectMeta> replicateToRegion(String objectKey, String targetRegion, List<PeerDHT> targetPeers) {
        DHTClient client = new DHTClient(peer);
        return client.get(metaKey(objectKey), null).thenCompose(metaObj -> {
            if (!(metaObj instanceof ObjectMeta)) return CompletableFuture.completedFuture(null);
            ObjectMeta meta = (ObjectMeta) metaObj;
            int replicas = meta.getReplicas();
            int ecM = meta.getEcM();
            int k = meta.getChunkCount();
            List<String> dataKeys = meta.getChunkKeys();
            List<String> parityKeys = new ArrayList<>(); for (int p = 0; p < ecM; p++) parityKeys.add(objectKey + "::parity" + p);
            // Fetch primary shards
            List<CompletionStage<Object>> pulls = new ArrayList<>();
            for (String dk : dataKeys) pulls.add(submitObjWithRetry(() -> client.get(replicas == 1 ? dk : dk + "::r0", null)));
            for (String pk : parityKeys) pulls.add(submitObjWithRetry(() -> client.get(replicas == 1 ? pk : pk + "::r0", null)));
            return allOfObjects(pulls).thenCompose(values -> {
                List<byte[]> dataParts = new ArrayList<>(); List<byte[]> parityParts = new ArrayList<>();
                for (int i = 0; i < dataKeys.size(); i++) dataParts.add(values.get(i) instanceof byte[] ? (byte[]) values.get(i) : null);
                for (int i = 0; i < parityKeys.size(); i++) parityParts.add(values.get(dataKeys.size() + i) instanceof byte[] ? (byte[]) values.get(dataKeys.size() + i) : null);
                int newReplicaIndex = replicas;
                List<CompletionStage<Void>> puts = new ArrayList<>(); int idx = 0;
                for (int i = 0; i < k; i++) {
                    byte[] part = dataParts.get(i); if (part == null) continue;
                    PeerDHT tp = targetPeers.get(idx % targetPeers.size()); idx++;
                    String rk = dataKeys.get(i) + "::r" + newReplicaIndex;
                    puts.add(submitVoidWithRetry(() -> new DHTClient(tp).put(rk, null, part)));
                }
                for (int pi = 0; pi < parityKeys.size(); pi++) {
                    byte[] part = parityParts.get(pi); if (part == null) continue;
                    PeerDHT tp = targetPeers.get(idx % targetPeers.size()); idx++;
                    String pk = parityKeys.get(pi) + "::r" + newReplicaIndex;
                    puts.add(submitVoidWithRetry(() -> new DHTClient(tp).put(pk, null, part)));
                }
                return allOf(puts).thenCompose(v -> {
                    // Extend placement
                    Map<String,List<String>> newPlacement = new HashMap<>(meta.getPlacement());
                    for (String dk : dataKeys) {
                        List<String> list = newPlacement.computeIfAbsent(dk, x -> new ArrayList<>());
                        for (PeerDHT tp : targetPeers) list.add(targetRegion + "|" + tp.peerAddress().inetAddress().getHostAddress() + ":" + tp.peerAddress().tcpPort());
                    }
                    for (String pk : parityKeys) {
                        List<String> list = newPlacement.computeIfAbsent(pk, x -> new ArrayList<>());
                        for (PeerDHT tp : targetPeers) list.add(targetRegion + "|" + tp.peerAddress().inetAddress().getHostAddress() + ":" + tp.peerAddress().tcpPort());
                    }
                    ObjectMeta updated = new ObjectMeta.Builder()
                            .objectKey(meta.getObjectKey())
                            .totalSize(meta.getTotalSize())
                            .chunkSize(meta.getChunkSize())
                            .chunkCount(meta.getChunkCount())
                            .chunkKeys(meta.getChunkKeys())
                            .replicas(meta.getReplicas() + 1)
                            .ec(meta.getEcK(), meta.getEcM())
                            .region(targetRegion)
                            .placement(newPlacement)
                            .version(meta.getVersion() + 1)
                            .createdAt(meta.getCreatedAt())
                            .build();
                    return new DHTClient(peer).put(metaKey(objectKey), null, updated).thenApply(x -> updated);
                });
            });
        });
    }

    private String metaKey(String objectKey) { return objectKey + "::meta"; }

    private CompletionStage<Void> submitVoidWithRetry(TaskSupplier<CompletionStage<Void>> supplier) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        exec.submit(() -> attemptVoid(supplier, 0, result));
        return result;
    }

    private CompletionStage<Object> submitObjWithRetry(TaskSupplier<CompletionStage<Object>> supplier) {
        CompletableFuture<Object> result = new CompletableFuture<>();
        exec.submit(() -> attemptObject(supplier, 0, result));
        return result;
    }

    private void attemptVoid(TaskSupplier<CompletionStage<Void>> supplier, int attempt, CompletableFuture<Void> sink) {
        try {
            window.acquire();
            supplier.get().whenComplete((v, ex) -> {
                window.release();
                if (ex == null) sink.complete(null);
                else if (attempt < maxRetries) attemptVoid(supplier, attempt + 1, sink);
                else sink.completeExceptionally(ex);
            });
        } catch (InterruptedException e) {
            sink.completeExceptionally(e);
        }
    }

    private void attemptObject(TaskSupplier<CompletionStage<Object>> supplier, int attempt, CompletableFuture<Object> sink) {
        try {
            window.acquire();
            supplier.get().whenComplete((v, ex) -> {
                window.release();
                if (ex == null) sink.complete(v);
                else if (attempt < maxRetries) attemptObject(supplier, attempt + 1, sink);
                else sink.completeExceptionally(ex);
            });
        } catch (InterruptedException e) {
            sink.completeExceptionally(e);
        }
    }

    private CompletionStage<Void> allOf(List<CompletionStage<Void>> stages) {
        CompletableFuture<?>[] arr = stages.stream().map(CompletionStage::toCompletableFuture).toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(arr);
    }

    private CompletionStage<List<Object>> allOfObjects(List<CompletionStage<Object>> stages) {
        CompletableFuture<?>[] arr = stages.stream().map(CompletionStage::toCompletableFuture).toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(arr).thenApply(v -> stages.stream()
                .map(CompletionStage::toCompletableFuture)
                .map(CompletableFuture::join)
                .collect(Collectors.toList()));
    }

    /** Functional supplier bridging exceptions. */
    private interface TaskSupplier<T> { T get(); }

    private ECCodec selectCodec(int ecM) {
        if (ecM > 0) {
            try { Class.forName("com.backblaze.erasure.ReedSolomon"); return new BackblazeECCodec(); }
            catch (ClassNotFoundException e) { return new XorECCodec(); }
        }
        return new XorECCodec();
    }

    /** Remove object: delete data replicas, parity shards and metadata. */
    public CompletionStage<Void> removeObject(String objectKey) {
        LOG.info("REMOVE object={}", objectKey);
        DHTClient metaClient = new DHTClient(peer);
        return metaClient.get(metaKey(objectKey), null).thenCompose(metaObj -> {
            if (!(metaObj instanceof ObjectMeta)) return CompletableFuture.completedFuture(null);
            ObjectMeta meta = (ObjectMeta) metaObj;
            int replicas = meta.getReplicas();
            int ecM = meta.getEcM();
            List<CompletionStage<Void>> deletions = new ArrayList<>();
            // data chunks
            for (String ck : meta.getChunkKeys()) {
                if (replicas == 1) {
                    deletions.add(submitVoidWithRetry(() -> new DHTClient(peer).delete(ck, null)));
                } else {
                    for (int r = 0; r < replicas; r++) {
                        String rk = ck + "::r" + r;
                        deletions.add(submitVoidWithRetry(() -> new DHTClient(peer).delete(rk, null)));
                    }
                }
            }
            // parity shards
            for (int p = 0; p < ecM; p++) {
                String base = objectKey + "::parity" + p;
                if (replicas == 1) {
                    deletions.add(submitVoidWithRetry(() -> new DHTClient(peer).delete(base, null)));
                } else {
                    for (int r = 0; r < replicas; r++) {
                        String pk = base + "::r" + r;
                        deletions.add(submitVoidWithRetry(() -> new DHTClient(peer).delete(pk, null)));
                    }
                }
            }
            // metadata
            deletions.add(submitVoidWithRetry(() -> new DHTClient(peer).delete(metaKey(objectKey), null)));
            return allOf(deletions);
        });
    }
}
