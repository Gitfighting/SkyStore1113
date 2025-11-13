package org.example;

import net.tomp2p.dht.PeerDHT;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * New acceptance demo: real-peer placement for PUT and replicate-on-read integrated in GET.
 */
public class ReplicationReadDemoMain {
    public static void main(String[] args) {
        int count = args.length >= 1 ? Integer.parseInt(args[0]) : 4;
        String host = args.length >= 2 ? args[1] : "127.0.0.1";
        int basePort = args.length >= 3 ? Integer.parseInt(args[2]) : ThreadLocalRandom.current().nextInt(20000, 30000);
        int replicas = args.length >= 4 ? Integer.parseInt(args[3]) : 1;
        int ecM = args.length >= 5 ? Integer.parseInt(args[4]) : 1;
        if (count < 3) throw new IllegalArgumentException("need >=3 peers");

        // Regions
        String[] regions = new String[]{"aws-us", "gcp-eu", "azure-ap"};

        // Start peers
        List<PeerDHT> peers = new ArrayList<>();
        PeerDHT seed = DHTNetwork.startPeer(host, basePort, 0);
        peers.add(seed);
        for (int i = 1; i < count; i++) {
            PeerDHT p = DHTNetwork.startPeer(host, basePort + i, i);
            DHTNetwork.bootstrap(p, host, basePort);
            peers.add(p);
        }
        System.out.println("started peers: " + peers.size() + ", seed=" + seed.peerAddress());

        // Map peer -> region and build placementPeers list
        Map<PeerDHT, String> peerRegions = new HashMap<>();
        for (int i = 0; i < peers.size(); i++) {
            peerRegions.put(peers.get(i), regions[i % regions.length]);
        }
        List<PeerDHT> placementPeers = new ArrayList<>(peers);

        // Writer in region-0
        PeerDHT writerPeer = peers.get(0);
        String writerRegion = peerRegions.get(writerPeer);
        TransferManager writer = TransferManager.create(writerPeer)
                .withPlacementPeers(placementPeers)
                .withPeerRegions(peerRegions)
                .withRegion(writerRegion);

        // Payload
        byte[] data = new byte[2 * 1024 * 1024];
        Arrays.fill(data, (byte) 'R');
        String objectKey = "replicate-demo-" + System.currentTimeMillis();

        // PUT with ecM and replicas
        ObjectMeta meta = writer.putObject(objectKey, data, replicas, ecM).toCompletableFuture().join();
        System.out.println("PUT done: replicas=" + meta.getReplicas() + ", ecM=" + meta.getEcM() + ", chunks=" + meta.getChunkCount());
        System.out.println("placement sample for chunk0: " + meta.getPlacement().getOrDefault(objectKey + "::0", Collections.emptyList()));

        // Reader in a different region
        PeerDHT readerPeer = peers.get(1);
        String readerRegion = peerRegions.get(readerPeer);
        TransferManager reader = TransferManager.create(readerPeer)
                .withPlacementPeers(placementPeers)
                .withPeerRegions(peerRegions)
                .withRegion(readerRegion);

        // GET triggers replicate-on-read if readerRegion has no replica yet
        byte[] got = reader.getObject(objectKey).toCompletableFuture().join();
        System.out.println("GET & replicate-on-read: dataOK=" + (got != null && got.length == data.length));

        // Fetch updated meta to verify replica added in readerRegion
        Object updated = new DHTClient(readerPeer).get(objectKey + "::meta", null).toCompletableFuture().join();
        if (updated instanceof ObjectMeta) {
            ObjectMeta m2 = (ObjectMeta) updated;
            System.out.println("meta after read: version=" + m2.getVersion() + ", replicas=" + m2.getReplicas());
            List<String> placements = m2.getPlacement().get(objectKey + "::0");
            boolean hasReaderRegion = false;
            if (placements != null) {
                for (String s : placements) {
                    int idx = s.indexOf('|'); if (idx > 0 && s.substring(0, idx).equals(readerRegion)) { hasReaderRegion = true; break; }
                }
            }
            System.out.println("replica present in readerRegion(" + readerRegion + ")=" + hasReaderRegion);
        } else {
            System.out.println("failed to fetch meta for verification");
        }

        // Graceful shutdown on exit
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (PeerDHT p : peers) DHTNetwork.shutdown(p);
        }));
         try { Thread.currentThread().join(); } catch (InterruptedException ignored) {}
    }
}

