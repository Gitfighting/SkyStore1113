package org.example;

import net.tomp2p.dht.PeerDHT;
import net.tomp2p.peers.Number160;
import net.tomp2p.peers.PeerAddress;

import java.util.Objects;

/**
 * Immutable description of a DHT node with its ID and network address.
 */
public final class DHTNode {
    private final Number160 nodeId;
    private final PeerAddress address;

    /**
     * Creates a new DHTNode descriptor.
     *
     * @param nodeId  the node's Number160 identifier
     * @param address the node's peer address
     */
    public DHTNode(Number160 nodeId, PeerAddress address) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.address = Objects.requireNonNull(address, "address");
    }

    /**
     * @return the node's Number160 identifier
     */
    public Number160 getNodeId() {
        return nodeId;
    }

    /**
     * @return the node's network address
     */
    public PeerAddress getAddress() {
        return address;
    }

    /**
     * Convenience factory for a live PeerDHT instance.
     *
     * @param peerDHT a running peer
     * @return descriptor for the given peer
     */
    public static DHTNode from(PeerDHT peerDHT) {
        return new DHTNode(peerDHT.peerID(), peerDHT.peerAddress());
    }

    @Override
    public String toString() {
        return "DHTNode{" +
                "nodeId=" + nodeId +
                ", address=" + address +
                '}';
    }
}

