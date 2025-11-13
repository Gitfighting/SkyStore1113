package org.example.cost;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Region pricing configuration for storage and transfer costs.
 * Storage unit: $/GB-month; Egress/Ingress unit: $/GB.
 */
public class RegionCostConfig {
    public static final class Costs {
        public final double storagePerGBMonth;
        public final double egressPerGB;
        public final double ingressPerGB;
        public Costs(double storagePerGBMonth, double egressPerGB, double ingressPerGB) {
            this.storagePerGBMonth = storagePerGBMonth;
            this.egressPerGB = egressPerGB;
            this.ingressPerGB = ingressPerGB;
        }
        @Override public String toString(){
            return "Costs{S="+storagePerGBMonth+", E="+egressPerGB+", I="+ingressPerGB+"}";
        }
    }

    private final Map<String, Costs> regions = new HashMap<>();

    /** Add or update region pricing. */
    public RegionCostConfig withRegion(String region, double storagePerGBMonth, double egressPerGB, double ingressPerGB) {
        regions.put(region, new Costs(storagePerGBMonth, egressPerGB, ingressPerGB));
        return this;
    }

    /** Get immutable view of all regions. */
    public Map<String, Costs> all() { return Collections.unmodifiableMap(regions); }

    /** Lookup region costs or null if not found. */
    public Costs get(String region) { return regions.get(region); }
}

