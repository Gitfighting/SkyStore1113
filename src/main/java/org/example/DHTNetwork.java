package org.example;

import net.tomp2p.connection.Bindings;
import net.tomp2p.dht.PeerBuilderDHT;
import net.tomp2p.dht.PeerDHT;
import net.tomp2p.futures.FutureBootstrap;
import net.tomp2p.futures.FutureDiscover;
import net.tomp2p.p2p.PeerBuilder;
import net.tomp2p.peers.Number160;
import net.tomp2p.peers.PeerAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;

/**
 * Stateless helpers for creating a single PeerDHT and bootstrapping it to a seed.
 * Use this in a multi-process deployment where each process owns exactly one peer.
 */
public final class DHTNetwork {
    private static final Logger LOG = LoggerFactory.getLogger(DHTNetwork.class);

    private DHTNetwork() {}

    /**
     * Start one PeerDHT bound to the given host/port with a deterministic id seed.
     *
     * @param host    bind interface or IP (e.g., 127.0.0.1 or 0.0.0.0)
     * @param port    listen port for TCP/UDP
     * @param idSeed  seed to derive Number160 id deterministically
     * @return running PeerDHT
     */
    public static PeerDHT startPeer(String host, int port, int idSeed) {
        try {
            Bindings b = new Bindings().addAddress(InetAddress.getByName(host));
            PeerBuilder pb = new PeerBuilder(Number160.createHash(idSeed)).bindings(b).ports(port);
            PeerDHT peer = new PeerBuilderDHT(pb.start()).start();
            LOG.info("Started peer id={} addr={}", peer.peerID(), peer.peerAddress());
            return peer;
        } catch (Exception e) {
            throw new RuntimeException("Failed to start peer on " + host + ":" + port, e);
        }
    }

    /**
     * Discover and bootstrap the given peer to the provided seed host/port.
     *
     * @param peer     the local peer
     * @param seedHost seed hostname/IP
     * @param seedPort seed port
     */
    public static void bootstrap(PeerDHT peer, String seedHost, int seedPort) {
        try {
            LOG.info("Bootstrapping {} -> {}:{}", peer.peerID(), seedHost, seedPort);
            FutureDiscover fd = peer.peer().discover().inetAddress(InetAddress.getByName(seedHost)).ports(seedPort).start();
            fd.awaitUninterruptibly();
            FutureBootstrap fb = peer.peer().bootstrap().inetAddress(InetAddress.getByName(seedHost)).ports(seedPort).start();
            fb.awaitUninterruptibly();
            if (!fb.isSuccess()) {
                throw new IllegalStateException("Bootstrap failed: " + fb.failedReason());
            }
        } catch (Exception e) {
            throw new RuntimeException("Bootstrap error to " + seedHost + ":" + seedPort, e);
        }
    }

    /**
     * Log a snapshot of currently known peers from the peerMap.
     */
    public static void logKnownPeers(PeerDHT peer) {
        try {
            LOG.info("Known peers of {}: {}", peer.peerID(), peer.peer().peerBean().peerMap().all());
        } catch (Exception e) {
            LOG.warn("Failed to log known peers", e);
        }
    }

    /**
     * Gracefully shutdown the peer.
     */
    public static void shutdown(PeerDHT peer) {
        try {
            LOG.info("Shutting down peer {}", peer.peerID());
            peer.shutdown().awaitUninterruptibly();
        } catch (Exception e) {
            LOG.warn("Error during shutdown", e);
        }
    }
}
