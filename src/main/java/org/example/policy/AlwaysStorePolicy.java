package org.example.policy;

import java.util.List;
import java.util.Map;

/** Always keep data locally: replicas=1, no EC, large TTL. */
public class AlwaysStorePolicy implements PlacementPolicy {
    @Override public String name(){ return "AlwaysStore"; }
    @Override public Decision decide(long size, Map<String, long[]> hists, List<String> candidates) {
        String region = candidates.isEmpty()?"local":candidates.get(0);
        return new Decision(1,0, 30L*24*3600, region); // 30d TTL
    }
}

