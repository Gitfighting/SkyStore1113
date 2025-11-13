package org.example.policy;

import java.util.List;
import java.util.Map;

/** EWMA policy: derive TTL from exponentially weighted moving average of inter-arrival times. */
public class EWMAPolicy implements PlacementPolicy {
    private double ewmaSec = 0.0;
    private final double alpha; // smoothing factor
    public EWMAPolicy(double alpha){ this.alpha = alpha; }
    @Override public String name(){ return "EWMA"; }
    @Override public Decision decide(long size, Map<String, long[]> hists, List<String> candidates) {
        String region = candidates.isEmpty()?"local":candidates.get(0);
        long[] bins = hists.getOrDefault(region, new long[0]);
        // crude: treat bin index as time scale
        double latest = 0.0;
        for (int i = bins.length-1; i >=0; i--) if (bins[i] > 0) { latest = i+1; break; }
        ewmaSec = ewmaSec==0? latest : (alpha*latest + (1-alpha)*ewmaSec);
        long ttl = (long) Math.max(1, ewmaSec);
        return new Decision(1,0, ttl, region);
    }
}

