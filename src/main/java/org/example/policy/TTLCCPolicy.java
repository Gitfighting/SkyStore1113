package org.example.policy;

import org.example.DHTHistogramManager;
import org.example.cost.CostModel;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Cost-centric TTL policy approximating SkyStore's histogram-based decision. */
public class TTLCCPolicy implements PlacementPolicy {
    private final DHTHistogramManager hist;
    private final CostModel costModel;
    private final String region;
    public TTLCCPolicy(DHTHistogramManager hist, CostModel costModel, String region) {
        this.hist = hist; this.costModel = costModel; this.region = region;
    }
    @Override public String name(){ return "TTLCCPolicy"; }
    @Override public Decision decide(long size, Map<String, long[]> hists, List<String> candidates) {
        String r = candidates.isEmpty()?region:candidates.get(0);
        double S = costModel.costs(r).storagePerGBMonth;
        double N = costModel.costs(r).egressPerGB;
        long ttl = hist.estimateTTL(r, S, N, size);
        return new Decision(1, 0, ttl, r);
    }
}

