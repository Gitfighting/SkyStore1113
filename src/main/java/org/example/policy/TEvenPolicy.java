package org.example.policy;

import java.util.List;
import java.util.Map;

/** T_even policy: TTL = N/S (seconds). */
public class TEvenPolicy implements PlacementPolicy {
    private final double storagePerGBMonth; private final double egressPerGB;
    public TEvenPolicy(double storagePerGBMonth, double egressPerGB){ this.storagePerGBMonth=storagePerGBMonth; this.egressPerGB=egressPerGB; }
    @Override public String name(){ return "TEven"; }
    @Override public Decision decide(long size, Map<String, long[]> hists, List<String> candidates) {
        String region = candidates.isEmpty()?"local":candidates.get(0);
        double Ssec = storagePerGBMonth / (30.0*24*3600.0);
        long ttl = (long) Math.max(1, egressPerGB / Math.max(1e-12, Ssec));
        return new Decision(1, 0, ttl, region);
    }
}

