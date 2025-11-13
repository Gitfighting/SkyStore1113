package org.example;

import net.tomp2p.dht.PeerDHT;
import net.tomp2p.peers.PeerAddress;

import java.util.*;

/**
 * Replication + EC placement strategy with round-robin selection over provided peers.
 * Supports arbitrary replicas and EC parity shards.
 */
public class DHTReplicationStrategy {
    private final List<PeerDHT> candidates;

    public DHTReplicationStrategy(List<PeerDHT> candidates) {
        this.candidates = Objects.requireNonNull(candidates);
    }

    /**
     * Compute placement for ordered chunk keys (data + parity) using round-robin and return address strings.
     * @param chunkKeys ordered chunk + parity keys
     * @param replicas replication factor per shard
     * @return map chunkKey -> list of peer address strings host:port
     */
    public Map<String, List<String>> place(List<String> chunkKeys, int replicas) {
        Map<String, List<String>> out = new HashMap<>();
        if (candidates.isEmpty()) return out;
        int base = 0;
        for (String ck : chunkKeys) {
            List<String> targets = new ArrayList<>(replicas);
            for (int r = 0; r < replicas; r++) {
                PeerDHT p = candidates.get((base + r) % candidates.size());
                PeerAddress pa = p.peerAddress();
                targets.add(pa.inetAddress().getHostAddress() + ":" + pa.tcpPort());
            }
            out.put(ck, targets);
            base++;
        }
        return out;
    }

    /**
     * Compute placement returning direct PeerDHT references for each replica slot.
     * @param chunkKeys ordered chunk + parity keys
     * @param replicas replication factor
     * @return map chunkKey -> list of PeerDHT (size = replicas)
     */
    public Map<String, List<PeerDHT>> placePeers(List<String> chunkKeys, int replicas) {
        Map<String, List<PeerDHT>> out = new HashMap<>();
        if (candidates.isEmpty()) return out;
        int base = 0;
        for (String ck : chunkKeys) {
            List<PeerDHT> targets = new ArrayList<>(replicas);
            for (int r = 0; r < replicas; r++) {
                targets.add(candidates.get((base + r) % candidates.size()));
            }
            out.put(ck, targets);
            base++;
        }
        return out;
    }
}
