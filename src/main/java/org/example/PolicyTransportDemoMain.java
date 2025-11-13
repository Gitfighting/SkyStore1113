package org.example;

import net.tomp2p.dht.PeerDHT;
import org.example.cost.CostModel;
import org.example.cost.RegionCostConfig;
import org.example.policy.*;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Comprehensive demo wiring strategies to real transport & storage layers:
 * - Starts a cluster of peers across regions
 * - For each policy: decides replicas/EC/TTL/writeRegion, performs PUT via TransferManager (write-local)
 * - Performs remote GETs from other regions triggering replicate-on-read
 * - Records histogram reads, caches object in region-local DHTStorageManager with TTL
 * - Shows cache eviction for short TTL policies, metadata replica growth after replicate-on-read
 */
public class PolicyTransportDemoMain {
    public static void main(String[] args) {
        int peerCount = args.length >= 1 ? Integer.parseInt(args[0]) : 6; // multiple of regions
        String host = args.length >= 2 ? args[1] : "127.0.0.1";
        int basePort = args.length >= 3 ? Integer.parseInt(args[2]) : ThreadLocalRandom.current().nextInt(25000, 30000);
        if (peerCount < 3) throw new IllegalArgumentException("need >=3 peers");

        // Regions and cost config (simplified)
        String[] regions = new String[]{"aws-us-east", "aws-eu-west", "gcp-us"};
        RegionCostConfig costCfg = new RegionCostConfig()
                .withRegion("aws-us-east", 0.023, 0.09, 0.00)
                .withRegion("aws-eu-west", 0.024, 0.09, 0.00)
                .withRegion("gcp-us", 0.020, 0.12, 0.00);
        CostModel costModel = new CostModel(costCfg);

        // Start seed peer
        PeerDHT seed = DHTNetwork.startPeer(host, basePort, 0);
        List<PeerDHT> peers = new ArrayList<>();
        peers.add(seed);
        for (int i = 1; i < peerCount; i++) {
            PeerDHT p = DHTNetwork.startPeer(host, basePort + i, i);
            DHTNetwork.bootstrap(p, host, basePort);
            peers.add(p);
        }
        System.out.println("Cluster started peers=" + peers.size() + " basePort=" + basePort);

        // Map peer -> region (round-robin)
        Map<PeerDHT, String> peerRegions = new HashMap<>();
        Map<String, List<PeerDHT>> regionPeers = new HashMap<>();
        for (int i = 0; i < peers.size(); i++) {
            String r = regions[i % regions.length];
            PeerDHT p = peers.get(i);
            peerRegions.put(p, r);
            regionPeers.computeIfAbsent(r, x -> new ArrayList<>()).add(p);
        }
        System.out.println("Region distribution: " + regionPeers);

        // Histogram manager & region-local caches
        DHTHistogramManager hist = new DHTHistogramManager();
        Map<String, DHTStorageManager> caches = new HashMap<>();
        for (String r : regions) caches.put(r, new DHTStorageManager());

        // Policies to evaluate
        List<PlacementPolicy> policies = Arrays.asList(
                new AlwaysStorePolicy(),
                new AlwaysEvictPolicy(),
                new TEvenPolicy(costCfg.get("aws-us-east").storagePerGBMonth, costCfg.get("aws-us-east").egressPerGB),
                new AWSMultiRegionPolicy(costModel, Arrays.asList(regions)),
                new TTLCCPolicy(hist, costModel, "aws-us-east"),
                new EWMAPolicy(0.6)
        );

        // Synthetic object payload
        byte[] payload = new byte[1024 * 1024]; // 1 MiB
        Arrays.fill(payload, (byte) 'X');
        long size = payload.length;
        Instant logicalTime = Instant.now();

        for (PlacementPolicy policy : policies) {
            String objectKey = policy.name() + "-obj-" + System.currentTimeMillis();
            // Decision using current histograms
            PlacementPolicy.Decision decision = policy.decide(size, hist.getBins(), Arrays.asList(regions));
            System.out.println("Policy=" + policy.name() + " decision=" + decision);

            // Writer peer chosen from decision.writeRegion (fallback first peer if none)
            PeerDHT writerPeer = choosePeerForRegion(regionPeers, decision.writeRegion);
            TransferManager writerTm = TransferManager.create(writerPeer)
                    .withPlacementPeers(peers)
                    .withPeerRegions(peerRegions)
                    .withRegion(decision.writeRegion);

            ObjectMeta meta = writerTm.putObject(objectKey, payload, decision.replicas, decision.ecM).toCompletableFuture().join();
            System.out.println("PUT meta chunks=" + meta.getChunkCount() + " replicas=" + meta.getReplicas() + " ecM=" + meta.getEcM() + " region=" + meta.getRegion());

            // Simulate reads from two other regions (if available) triggering replicate-on-read
            List<String> otherRegions = new ArrayList<>();
            for (String r : regions) if (!r.equals(decision.writeRegion)) otherRegions.add(r);
            Collections.shuffle(otherRegions);
            int readRegions = Math.min(2, otherRegions.size());
            for (int i = 0; i < readRegions; i++) {
                String rr = otherRegions.get(i);
                PeerDHT readerPeer = choosePeerForRegion(regionPeers, rr);
                TransferManager readerTm = TransferManager.create(readerPeer)
                        .withPlacementPeers(peers)
                        .withPeerRegions(peerRegions)
                        .withRegion(rr);
                // Logical time progresses (simulate inter-arrival)
                logicalTime = logicalTime.plusSeconds( (i+1) * (policy instanceof AlwaysEvictPolicy ? 2 : 10) );
                hist.recordRead(rr, size, logicalTime);
                byte[] got = readerTm.getObject(objectKey).toCompletableFuture().join();
                boolean ok = got != null && got.length == payload.length;
                System.out.println("GET from region=" + rr + " ok=" + ok + " replicate-on-read invoked?=" + (ok));
                // Cache locally with policy TTL
                long ttlMillis = decision.ttlSeconds * 1000L;
                caches.get(rr).store(objectKey, got, ttlMillis);
                System.out.println("Cached in region=" + rr + " ttlSec=" + decision.ttlSeconds);
                // Fetch updated meta to view replica expansion
                Object metaAfter = new DHTClient(readerPeer).get(objectKey + "::meta", null).toCompletableFuture().join();
                if (metaAfter instanceof ObjectMeta) {
                    ObjectMeta m2 = (ObjectMeta) metaAfter;
                    System.out.println("Meta version=" + m2.getVersion() + " replicas=" + m2.getReplicas());
                }
            }

            // TTL eviction demonstration for short TTL (AlwaysEvict) and histogram TTL estimation
            if (decision.ttlSeconds <= 10) {
                try { Thread.sleep((decision.ttlSeconds + 1) * 1000L); } catch (InterruptedException ignored) {}
                String testRegion = otherRegions.isEmpty() ? decision.writeRegion : otherRegions.get(0);
                boolean present = caches.get(testRegion).load(objectKey).isPresent();
                System.out.println("Post-TTL cache present region=" + testRegion + " -> " + present);
            }

            // Show histogram-derived TTL estimate for write region (only after some reads)
            long estTTL = hist.estimateTTL(decision.writeRegion,
                    costCfg.get(decision.writeRegion).storagePerGBMonth,
                    costCfg.get(decision.writeRegion).egressPerGB,
                    size);
            System.out.println("Histogram estimated TTL for writeRegion=" + decision.writeRegion + " => " + estTTL + "s");
            System.out.println("----");
        }

        // Final cost comparison: single replica in each region
        Map<String, Long> syntheticReads = new HashMap<>();
        syntheticReads.put("aws-eu-west", 50L);
        syntheticReads.put("gcp-us", 20L);
        for (String baseRegion : regions) {
            double monthly = costModel.estimateMonthlyTotal(Collections.singletonList(baseRegion), syntheticReads, size);
            System.out.println("Monthly cost if base replica in " + baseRegion + " => $" + String.format(Locale.US, "%.4f", monthly));
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (PeerDHT p : peers) DHTNetwork.shutdown(p);
        }));
        try { Thread.currentThread().join(); } catch (InterruptedException ignored) {}
    }

    private static PeerDHT choosePeerForRegion(Map<String, List<PeerDHT>> regionPeers, String region) {
        List<PeerDHT> list = regionPeers.get(region);
        if (list == null || list.isEmpty()) return regionPeers.values().iterator().next().get(0);
        return list.get(ThreadLocalRandom.current().nextInt(list.size()));
    }
}

