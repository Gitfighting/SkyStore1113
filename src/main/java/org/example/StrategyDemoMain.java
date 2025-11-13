package org.example;

import org.example.cost.CostModel;
import org.example.cost.RegionCostConfig;
import org.example.policy.*;

import java.time.Instant;
import java.util.*;

/**
 * Strategy-driven demo: build cost model + histograms, run several policies to decide placement,
 * validate that cost model picks cheapest region and histogram TTL reacts to access patterns.
 */
public class StrategyDemoMain {
    public static void main(String[] args) {
        // 1) Build cost model
        RegionCostConfig cfg = new RegionCostConfig()
                .withRegion("aws-us-east", 0.023, 0.09, 0.00)
                .withRegion("aws-eu-west", 0.024, 0.09, 0.00)
                .withRegion("gcp-us", 0.020, 0.12, 0.00)
                .withRegion("azure-eu", 0.025, 0.10, 0.00);
        CostModel cost = new CostModel(cfg);

        // 2) Histogram manager: simulate reads in different regions
        DHTHistogramManager hist = new DHTHistogramManager();
        long size = 100L * 1024 * 1024; // 100 MiB object
        Instant t = Instant.now();
        // Region A has frequent hits
        for (int i=0;i<5;i++) { hist.recordRead("aws-us-east", size, t = t.plusSeconds(3)); }
        // Region B has sparse hits
        for (int i=0;i<3;i++) { hist.recordRead("aws-eu-west", size, t = t.plusSeconds(600)); }

        // 3) Candidate regions
        List<String> candidates = Arrays.asList("aws-us-east", "aws-eu-west", "gcp-us", "azure-eu");
        Map<String,long[]> hists = hist.getBins();

        // 4) Strategies
        List<PlacementPolicy> policies = Arrays.asList(
                new AlwaysStorePolicy(),
                new AlwaysEvictPolicy(),
                new TEvenPolicy(cfg.get("aws-us-east").storagePerGBMonth, cfg.get("aws-us-east").egressPerGB),
                new AWSMultiRegionPolicy(cost, candidates),
                new TTLCCPolicy(hist, cost, "aws-us-east"),
                new EWMAPolicy(0.6)
        );

        // 5) Run decisions
        for (PlacementPolicy p : policies) {
            PlacementPolicy.Decision d = p.decide(size, hists, candidates);
            System.out.println("Policy="+p.name()+" -> "+d);
        }

        // 6) Validate chooseBestWriteRegion
        String best = cost.chooseBestWriteRegion(candidates, size);
        System.out.println("Cheapest write region for "+size+"B: "+best+" (S="+cfg.get(best).storagePerGBMonth+")");

        // 7) Show TTL estimation for two regions via histogram-based policy
        long ttlUSEast = hist.estimateTTL("aws-us-east", cfg.get("aws-us-east").storagePerGBMonth, cfg.get("aws-us-east").egressPerGB, size);
        long ttlEUWest = hist.estimateTTL("aws-eu-west", cfg.get("aws-eu-west").storagePerGBMonth, cfg.get("aws-eu-west").egressPerGB, size);
        System.out.println("Estimated TTL aws-us-east="+ttlUSEast+"s, aws-eu-west="+ttlEUWest+"s");

        // 8) Example of monthly cost estimate
        double monthly = cost.estimateMonthlyTotal(Collections.singletonList(best),
                new HashMap<String,Long>(){{ put("aws-eu-west", 100L); put("gcp-us", 50L); }}, size);
        System.out.println("Estimated monthly total with replicas=["+best+"]: $"+String.format(Locale.US, "%.2f", monthly));
    }
}

