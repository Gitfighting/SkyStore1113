package org.example.policy;

import org.example.cost.CostModel;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Simple multi-region policy: choose cheapest write region, keep replicas=1, no EC. */
public class AWSMultiRegionPolicy implements PlacementPolicy {
    private final CostModel costModel;
    private final List<String> candidateRegions;
    public AWSMultiRegionPolicy(CostModel costModel, List<String> candidateRegions) {
        this.costModel = costModel; this.candidateRegions = new ArrayList<>(candidateRegions);
    }
    @Override public String name(){ return "AWSMultiRegion"; }
    @Override public Decision decide(long size, Map<String, long[]> hists, List<String> candidates) {
        List<String> pool = candidates.isEmpty() ? candidateRegions : candidates;
        String region = costModel.chooseBestWriteRegion(pool, size);
        return new Decision(1, 0, 7L*24*3600, region); // default TTL 7d
    }
}

