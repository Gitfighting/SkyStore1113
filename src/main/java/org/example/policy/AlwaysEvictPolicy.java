package org.example.policy;

import java.util.List;
import java.util.Map;

/** Minimal caching: replicas=1, no EC, small TTL forces frequent eviction. */
public class AlwaysEvictPolicy implements PlacementPolicy {
    @Override public String name(){ return "AlwaysEvict"; }
    @Override public Decision decide(long size, Map<String, long[]> hists, List<String> candidates) {
        String region = candidates.isEmpty()?"local":candidates.get(0);
        return new Decision(1,0, 5L, region); // 5s TTL
    }
}

