package org.example.cost;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Cost model: estimate storage + transfer cost and choose optimal write region.
 */
public class CostModel {
    private final RegionCostConfig config;
    public CostModel(RegionCostConfig config) { this.config = Objects.requireNonNull(config); }

    /** Convenience: register region pricing via model. */
    public CostModel withRegion(String region, double storagePerGBMonth, double egressPerGB, double ingressPerGB) {
        config.withRegion(region, storagePerGBMonth, egressPerGB, ingressPerGB);
        return this;
    }

    /** Estimate write cost (first month) for storing an object of size bytes in region. */
    public double estimateWriteCost(String region, long sizeBytes) {
        RegionCostConfig.Costs c = config.get(region);
        if (c == null) return Double.POSITIVE_INFINITY;
        double gb = sizeBytes / 1_000_000_000.0;
        return c.storagePerGBMonth * gb;
    }

    /** Estimate a single read from source->dest (egress charged at source; ingress optionally). */
    public double estimateSingleReadCost(String sourceRegion, String destRegion, long sizeBytes) {
        if (Objects.equals(sourceRegion, destRegion)) return 0.0; // local hit
        RegionCostConfig.Costs src = config.get(sourceRegion);
        RegionCostConfig.Costs dst = config.get(destRegion);
        if (src == null || dst == null) return Double.POSITIVE_INFINITY;
        double gb = sizeBytes / 1_000_000_000.0;
        return src.egressPerGB * gb + dst.ingressPerGB * gb; // simple additive model
    }

    /** Choose best region for initial write minimizing storage cost. */
    public String chooseBestWriteRegion(long sizeBytes) {
        double best = Double.POSITIVE_INFINITY; String bestRegion = null;
        for (Map.Entry<String, RegionCostConfig.Costs> e : config.all().entrySet()) {
            double cost = estimateWriteCost(e.getKey(), sizeBytes);
            if (cost < best) { best = cost; bestRegion = e.getKey(); }
        }
        return bestRegion;
    }

    /** Choose best write region among candidates. */
    public String chooseBestWriteRegion(Collection<String> candidates, long sizeBytes) {
        double best = Double.POSITIVE_INFINITY; String bestRegion = null;
        for (String r : candidates) {
            double cost = estimateWriteCost(r, sizeBytes);
            if (cost < best) { best = cost; bestRegion = r; }
        }
        return bestRegion;
    }

    /** Choose best read source among given candidates for a destination region. */
    public String chooseBestReadSource(Collection<String> sourceRegions, String destRegion, long sizeBytes) {
        double best = Double.POSITIVE_INFINITY; String chosen = null;
        for (String s : sourceRegions) {
            double c = estimateSingleReadCost(s, destRegion, sizeBytes);
            if (c < best) { best = c; chosen = s; }
        }
        return chosen;
    }

    /** Aggregate monthly cost: storage across replicaRegions + expected remote read costs. */
    public double estimateMonthlyTotal(List<String> replicaRegions, Map<String, Long> readFreqPerRegion, long sizeBytes) {
        double gb = sizeBytes / 1_000_000_000.0;
        double storage = 0.0;
        for (String r : replicaRegions) {
            RegionCostConfig.Costs c = config.get(r); if (c != null) storage += c.storagePerGBMonth * gb;
        }
        double transfer = 0.0;
        for (Map.Entry<String, Long> e : readFreqPerRegion.entrySet()) {
            String reader = e.getKey(); long reads = e.getValue();
            boolean local = replicaRegions.contains(reader);
            if (!local) {
                // choose cheapest source among replicas
                String src = chooseBestReadSource(replicaRegions, reader, sizeBytes);
                transfer += reads * estimateSingleReadCost(src, reader, sizeBytes);
            }
        }
        return storage + transfer;
    }

    /** Generic estimate alias for external integration to compute monthly total cost. */
    public double estimate(List<String> replicas, Map<String, Long> readFreqPerRegion, long sizeBytes) {
        return estimateMonthlyTotal(replicas, readFreqPerRegion, sizeBytes);
    }

    public RegionCostConfig.Costs costs(String region) { return config.get(region); }
}
