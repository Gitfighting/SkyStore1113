package org.example;

import net.tomp2p.dht.PeerDHT;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Demo main for EC reconstruction, TTL expiration, and cost-aware replicate-on-read.
 * Steps:
 *  1) Start fixed provider nodes with region tags
 *  2) PUT with EC (k+m) and replicas, placement round-robin across peers
 *  3) Delete one data chunk to simulate loss; GET triggers EC rebuild
 *  4) TTL cache demo
 *  5) CostModel chooses cheapest source for a cross-region read; simulate replicate-on-read
 */
public class ECAndTTLDemoMain {
    private static class Provider {
        final String region; final PeerDHT peer;
        Provider(String region, PeerDHT peer){ this.region=region; this.peer=peer; }
    }

    private static class CostModel {
        static class Price { final double storage, egress, ingress; Price(double s,double e,double i){storage=s;egress=e;ingress=i;} }
        private final Map<String, Price> matrix = new HashMap<>();
        CostModel withRegion(String region, double storage, double egress, double ingress){ matrix.put(region, new Price(storage,egress,ingress)); return this; }
        double readCost(String srcRegion, String dstRegion, long bytes){
            if (Objects.equals(srcRegion, dstRegion)) return 0.0; // same region, ignore
            Price p = matrix.getOrDefault(srcRegion, new Price(0,0,0));
            // approximate: pay egress at source + ingress at dest
            Price dst = matrix.getOrDefault(dstRegion, new Price(0,0,0));
            return (p.egress + dst.ingress) * (bytes / (1024.0*1024.0*1024.0)); // $/GB * GB
        }
        String chooseBestSource(String dstRegion, Collection<String> srcRegions, long bytes){
            String best = null; double bestC = Double.MAX_VALUE;
            for (String s : srcRegions) { double c = readCost(s, dstRegion, bytes); if (c < bestC) { bestC = c; best = s; } }
            return best;
        }
    }

    public static void main(String[] args) {
        int count = args.length >= 1 ? Integer.parseInt(args[0]) : 4;
        String host = args.length >= 2 ? args[1] : "127.0.0.1";
        int basePort = args.length >= 3 ? Integer.parseInt(args[2]) : ThreadLocalRandom.current().nextInt(20_000, 30_000);
        int k = args.length >= 4 ? Integer.parseInt(args[3]) : 4; // data shards
        int m = args.length >= 5 ? Integer.parseInt(args[4]) : 2; // parity shards
        int replicas = args.length >= 6 ? Integer.parseInt(args[5]) : 1;
        if (count < 3) throw new IllegalArgumentException("need at least 3 peers for multi-region demo");

        // Regions and cost matrix (example numbers $/GB)
        String[] regions = new String[]{"aws-us", "gcp-eu", "azure-ap"};
        CostModel cost = new CostModel()
                .withRegion("aws-us", 0.023, 0.09, 0.00)
                .withRegion("gcp-eu", 0.020, 0.12, 0.00)
                .withRegion("azure-ap", 0.024, 0.10, 0.00);

        // Start provider nodes and tag regions round-robin
        List<Provider> providers = new ArrayList<>();
        PeerDHT seed = DHTNetwork.startPeer(host, basePort, 0);
        providers.add(new Provider(regions[0], seed));
        for (int i = 1; i < count; i++) {
            PeerDHT p = DHTNetwork.startPeer(host, basePort + i, i);
            DHTNetwork.bootstrap(p, host, basePort);
            providers.add(new Provider(regions[i % regions.length], p));
        }
        List<PeerDHT> allPeers = new ArrayList<>();
        for (Provider pv : providers) allPeers.add(pv.peer);
        System.out.println("providers started: " + count + " seed=" + seed.peerAddress());

        // Prepare payload (~2MB to multi-chunk)
        byte[] data = new byte[2 * 1024 * 1024];
        Arrays.fill(data, (byte) 'A');
        String objectKey = "obj-" + System.currentTimeMillis();

        // Choose write region (random here) and writer peer
        Provider writer = providers.get(0);
        TransferManager tmWriter = TransferManager.create(writer.peer).withPlacementPeers(allPeers).withRegion(writer.region);
        ObjectMeta meta = tmWriter.putObject(objectKey, data, replicas, m).toCompletableFuture().join();
        System.out.println("PUT k=" + k + " m=" + m + " replicas=" + replicas + " region=" + writer.region + " chunks=" + meta.getChunkCount());

        // Simulate loss: delete first chunk's primary replica
        new DHTClient(seed).delete(objectKey + "::0", null).toCompletableFuture().join();
        System.out.println("deleted chunk: " + objectKey + "::0");

        // Cross-region read from a different region client; choose cheapest existing region
        String dstRegion = providers.get(1).region;
        Set<String> srcRegions = new HashSet<>(Arrays.asList(regions)); // assume replicas present across all for demo
        String chosen = cost.chooseBestSource(dstRegion, srcRegions, data.length);
        System.out.println("replicate-on-read decision: from=" + chosen + " to=" + dstRegion + " cost=$" + cost.readCost(chosen, dstRegion, data.length));

        // Perform replication to destination region to optimize subsequent reads
        ObjectMeta updated = tmWriter.replicateToRegion(objectKey, dstRegion, Arrays.asList(providers.get(1).peer)).toCompletableFuture().join();
        System.out.println("replicated meta: version=" + updated.getVersion() + " replicas=" + updated.getReplicas());

        // Read from a reader in the destination region (use its peer)
        Provider reader = providers.get(1);
        TransferManager tmReader = TransferManager.create(reader.peer).withPlacementPeers(allPeers).withRegion(reader.region);
        byte[] fetched = tmReader.getObject(objectKey).toCompletableFuture().join();
        System.out.println("EC rebuild verify: " + (fetched != null && Arrays.equals(fetched, data) ? "OK" : "FAIL"));

        // Simulate replicate-on-read: after successful GET in dstRegion, write-local cache and (optionally) push replicas to dst peers
        DHTStorageManager cache = new DHTStorageManager();
        cache.store("cache:" + objectKey, fetched, 1_000);
        boolean cacheHit = cache.load("cache:" + objectKey).isPresent();
        System.out.println("write-local cache after read: " + (cacheHit ? "HIT" : "MISS"));

        // TTL expiration demo
        cache.store("hotKey", "hotValue", 300);
        try { Thread.sleep(500); } catch (InterruptedException ignored) {}
        boolean ttlMiss = !cache.load("hotKey").isPresent();
        System.out.println("TTL expired -> miss: " + ttlMiss);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (Provider p : providers) DHTNetwork.shutdown(p.peer);
        }));
        try { Thread.currentThread().join(); } catch (InterruptedException ignored) {}
    }
}
