package org.example;

import net.tomp2p.dht.PeerDHT;

/**
 * Launch an in-process TomP2P cluster (demo version without storing all peer references).
 * Args (optional positional): [count] [host] [basePort]
 * Defaults: count=10, host=127.0.0.1, basePort=8801
 * Demonstration: master peer PUTs a value; first follower peer GETs it.
 */
public class DHTNodeMain {
    private static final int DEFAULT_COUNT = 10;
    private static final String DEFAULT_HOST = "127.0.0.1";
    private static final int DEFAULT_BASE_PORT = 8801;

    public static void main(String[] args) {
        int count = args.length >= 1 ? Integer.parseInt(args[0]) : DEFAULT_COUNT;
        String host = args.length >= 2 ? args[1] : DEFAULT_HOST;
        int basePort = args.length >= 3 ? Integer.parseInt(args[2]) : DEFAULT_BASE_PORT;

        if (count <= 0) throw new IllegalArgumentException("count must be > 0");
        if (basePort < 1024 || basePort + count - 1 > 65535) throw new IllegalArgumentException("port range invalid");

        // Start master
        PeerDHT master = DHTNetwork.startPeer(host, basePort, 0);
        System.out.println("master: " + master.peerAddress());

        // Start followers; keep only first follower reference for GET test
        PeerDHT firstFollower = null;
        for (int i = 1; i < count; i++) {
            int port = basePort + i;
            PeerDHT p = DHTNetwork.startPeer(host, port, i);
            DHTNetwork.bootstrap(p, master.peerAddress().inetAddress().getHostAddress(), master.peerAddress().tcpPort());
            if (i == 1) firstFollower = p;
            if (i <= 10 || i % 100 == 0) {
                System.out.println("started peer[" + i + "] port=" + port);
            }
        }
        System.out.println("cluster ready count=" + count + " host=" + host + " basePort=" + basePort);

        // Demo PUT/GET: master writes, first follower reads (if exists)
        String key = "demo-key-" + System.currentTimeMillis();
        String value = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        new DHTClient(master).put(key, null, value).toCompletableFuture().join();
        Object got = firstFollower != null ? new DHTClient(firstFollower).get(key, null).toCompletableFuture().join() : null;
        System.out.println("demo PUT key=" + key + " value=" + value);
        System.out.println("demo GET from first follower result=" + got);

        // Optional extra random GET from master itself to show consistency
        Object loopback = new DHTClient(master).get(key, null).toCompletableFuture().join();
        System.out.println("loopback GET from master result=" + loopback);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            DHTNetwork.shutdown(master);

        }));
        try { Thread.currentThread().join(); } catch (InterruptedException ignored) {}
    }
}
