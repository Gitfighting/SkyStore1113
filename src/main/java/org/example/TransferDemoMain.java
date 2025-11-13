package org.example;

import net.tomp2p.dht.PeerDHT;

import java.util.Arrays;

/**
 * Demo main: start N peers (in-process), master performs a full object transfer via TransferManager
 * (chunked parallel PUT, metadata write), another peer GETs and verifies content, then DELETEs.
 *
 * Args (optional positional): [count] [host] [basePort]
 * Defaults: count=3, host=127.0.0.1, basePort=9901
 */
public class TransferDemoMain {
    private static final int DEFAULT_COUNT = 3;
    private static final String DEFAULT_HOST = "127.0.0.1";
    private static final int DEFAULT_BASE_PORT = 9901;

    public static void main(String[] args) {
        int count = args.length >= 1 ? Integer.parseInt(args[0]) : DEFAULT_COUNT;
        String host = args.length >= 2 ? args[1] : DEFAULT_HOST;
        int basePort = args.length >= 3 ? Integer.parseInt(args[2]) : DEFAULT_BASE_PORT;
        if (count <= 0) throw new IllegalArgumentException("count must be > 0");
        if (basePort < 1024 || basePort + count - 1 > 65535) throw new IllegalArgumentException("port range invalid");

        // start master
        PeerDHT master = DHTNetwork.startPeer(host, basePort, 0);
        System.out.println("master: " + master.peerAddress());
        // start followers; keep only first follower for GET/DELETE
        PeerDHT firstFollower = null;
        for (int i = 1; i < count; i++) {
            int port = basePort + i;
            PeerDHT p = DHTNetwork.startPeer(host, port, i);
            DHTNetwork.bootstrap(p, master.peerAddress().inetAddress().getHostAddress(), master.peerAddress().tcpPort());
            if (i == 1) firstFollower = p;
            if (i <= 10 || i % 100 == 0) System.out.println("started peer[" + i + "] port=" + port);
        }
        System.out.println("cluster ready count=" + count + " host=" + host + " basePort=" + basePort);

        // Prepare an object > 1MB to trigger multiple chunks (default 512KB per chunk)
        byte[] data = new byte[2 * 1024 * 1024];
        Arrays.fill(data, (byte) 'A');
        String objectKey = "obj-" + System.currentTimeMillis();

        // PUT via TransferManager on master
        TransferManager writer = TransferManager.create(master);
        ObjectMeta meta = writer.putObject(objectKey, data).toCompletableFuture().join();
        System.out.println("PUT done: key=" + objectKey + ", chunks=" + meta.getChunkCount() + ", size=" + meta.getTotalSize());

        // GET via TransferManager on firstFollower (or master if no follower)
        PeerDHT readerPeer = firstFollower != null ? firstFollower : master;
        TransferManager reader = TransferManager.create(readerPeer);
        byte[] fetched = reader.getObject(objectKey).toCompletableFuture().join();
        boolean ok = fetched != null && fetched.length == data.length && Arrays.equals(fetched, data);
        System.out.println("GET verify: " + (ok ? "OK" : "MISMATCH") + ", bytes=" + (fetched == null ? -1 : fetched.length));

        Object metaAfter1 = new DHTClient(readerPeer).get(objectKey + "::meta", null).toCompletableFuture().join();
        System.out.println("DELETE meta check: " + (metaAfter1 == null ? "removed" : "still-present"));

        // DELETE (from reader side)
        reader.removeObject(objectKey).toCompletableFuture().join();
        Object metaAfter = new DHTClient(readerPeer).get(objectKey + "::meta", null).toCompletableFuture().join();
        System.out.println("DELETE meta check: " + (metaAfter == null ? "removed" : "still-present"));

        final PeerDHT ff = firstFollower; // capture for lambda
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            DHTNetwork.shutdown(master);
            if (ff != null) DHTNetwork.shutdown(ff);
        }));

        try { Thread.currentThread().join(); } catch (InterruptedException ignored) {}
    }
}
