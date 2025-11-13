package org.example.policy;

import org.example.ObjectMeta;

import java.util.List;
import java.util.Map;

/**
 * Strategy interface deciding replication / EC and TTL decisions.
 */
public interface PlacementPolicy {
    String name();
    /** Decide replicas and ecM given access histogram & cost hints. */
    Decision decide(long objectSizeBytes, Map<String, long[]> regionHistograms, List<String> candidateRegions);

    final class Decision {
        public final int replicas; public final int ecM; public final long ttlSeconds; public final String writeRegion;
        public Decision(int replicas, int ecM, long ttlSeconds, String writeRegion) {
            this.replicas = replicas; this.ecM = ecM; this.ttlSeconds = ttlSeconds; this.writeRegion = writeRegion; }
        @Override public String toString(){return "Decision{rep="+replicas+", ecM="+ecM+", ttl="+ttlSeconds+", region="+writeRegion+"}";}
    }

    /** Hook for migration decision after GET (optional). */
    default boolean shouldMigrate(ObjectMeta meta, String targetRegion) { return false; }
}

