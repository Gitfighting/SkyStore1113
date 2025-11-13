package org.example;

import net.tomp2p.dht.PeerDHT;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class TomP2PClusterTest {
    private static final List<PeerDHT> peers = new ArrayList<>();

    @BeforeAll
    static void init() {
        // start 3 local peers on different ports
        peers.add(DHTNetwork.startPeer("127.0.0.1", 49000, 0));
        peers.add(DHTNetwork.startPeer("127.0.0.1", 49001, 1));
        peers.add(DHTNetwork.startPeer("127.0.0.1", 49002, 2));
        // bootstrap 1 and 2 to 0
        DHTNetwork.bootstrap(peers.get(1), "127.0.0.1", 49000);
        DHTNetwork.bootstrap(peers.get(2), "127.0.0.1", 49000);
        DHTNetwork.logKnownPeers(peers.get(0));
    }

    @AfterAll
    static void shutdown() {
        for (PeerDHT p : peers) {
            DHTNetwork.shutdown(p);
        }
        peers.clear();
    }

    @Test
    void testPutGetRemove() throws Exception {
        String domain = null; // no domain for simple flow
        PeerDHT writer = peers.get(ThreadLocalRandom.current().nextInt(peers.size()));
        PeerDHT reader = peers.get(ThreadLocalRandom.current().nextInt(peers.size()));
        DHTClient cw = new DHTClient(writer);
        DHTClient cr = new DHTClient(reader);
        cw.put("k1", domain, "hello").toCompletableFuture().get();
        Object v = cr.get("k1", domain).toCompletableFuture().get();
        Assertions.assertEquals("hello", v);
        cr.delete("k1", domain).toCompletableFuture().get();
        Object after = cw.get("k1", domain).toCompletableFuture().get();
        Assertions.assertNull(after);
    }
}
