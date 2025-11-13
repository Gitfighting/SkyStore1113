package org.example;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Histogram of access inter-arrival times per region (bytes-weighted).
 * Simplified: use logarithmic bins covering [1s .. ~1year].
 */
public class DHTHistogramManager {
    private static final long[] BOUNDS_SEC; // bin upper bounds in seconds
    static {
        // 60 bins for seconds [1..60], then minutes [2..120], hours [3..72], days [2..60], months [2..24]
        long[] tmp = new long[100]; int idx = 0;
        for (int s = 1; s <= 60 && idx < tmp.length; s++) tmp[idx++] = s;
        for (int m = 2; m <= 120 && idx < tmp.length; m+=2) tmp[idx++] = m*60L;
        for (int h = 3; h <= 72 && idx < tmp.length; h+=3) tmp[idx++] = h*3600L;
        for (int d = 2; d <= 60 && idx < tmp.length; d+=2) tmp[idx++] = d*86400L;
        for (int mo = 2; mo <= 24 && idx < tmp.length; mo+=2) tmp[idx++] = mo*30L*86400L;
        BOUNDS_SEC = Arrays.copyOf(tmp, idx);
    }

    public static final class RegionStats {
        final long[] bytesInBin = new long[BOUNDS_SEC.length+1];
        volatile long lastReadEpochSec = 0;
        volatile long lastBytes = 0;
    }

    private final Map<String, RegionStats> stats = new ConcurrentHashMap<>();

    /** Record a read event for a region with the amount of bytes using current time. */
    public void recordRead(String region, long bytes) {
        recordRead(region, bytes, Instant.now());
    }

    /**
     * Record a read event at a provided time instant. Useful for deterministic tests/demos without Thread.sleep.
     * @param region logical region name
     * @param bytes amount of bytes read
     * @param now the timestamp of the read
     */
    public void recordRead(String region, long bytes, Instant now) {
        long nowSec = now.getEpochSecond();
        RegionStats rs = stats.computeIfAbsent(region, r -> new RegionStats());
        if (rs.lastReadEpochSec > 0) {
            long delta = Math.max(1, nowSec - rs.lastReadEpochSec);
            int bin = binIndex(delta);
            rs.bytesInBin[bin] += Math.max(bytes, rs.lastBytes); // weighted by bytes
        }
        rs.lastReadEpochSec = nowSec;
        rs.lastBytes = bytes;
    }

    /** Return a defensive copy of histogram bins for a region. */
    public long[] getBins(String region) {
        RegionStats rs = stats.get(region);
        if (rs == null) return new long[BOUNDS_SEC.length+1];
        return Arrays.copyOf(rs.bytesInBin, rs.bytesInBin.length);
    }

    /**
     * Return a snapshot of all region histograms as immutable copies.
     * @return map region -> long[] bins (defensive copies)
     */
    public Map<String,long[]> getBins() {
        return stats.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> Arrays.copyOf(e.getValue().bytesInBin, e.getValue().bytesInBin.length)));
    }

    /** Estimate best TTL (seconds) for a region given costs S ($/GB-month) and N ($/GB). */
    public long estimateTTL(String region, double storagePerGBMonth, double egressPerGB, long objectSizeBytes) {
        RegionStats rs = stats.get(region);
        if (rs == null) return 0L;
        double gb = objectSizeBytes / 1_000_000_000.0;
        // Convert storage to $/GB-second
        double Ssec = storagePerGBMonth / (30.0*24*3600.0);
        // Evaluate discrete TTL candidates at bin bounds
        long bestTTL = 0; double bestCost = Double.POSITIVE_INFINITY;
        for (int i = 0; i < BOUNDS_SEC.length; i++) {
            long ttl = BOUNDS_SEC[i];
            double expected = 0.0;
            // hits: bins within TTL pay storage up to average dwell time
            for (int b = 0; b <= i; b++) {
                double bt = avgTimeOfBin(b);
                expected += rs.bytesInBin[b] * (bt * Ssec * gb);
            }
            // misses: bins beyond TTL pay egress + TTL storage
            for (int b = i+1; b < rs.bytesInBin.length; b++) {
                expected += rs.bytesInBin[b] * (egressPerGB * gb + ttl * Ssec * gb);
            }
            if (expected < bestCost) { bestCost = expected; bestTTL = ttl; }
        }
        return bestTTL;
    }

    private int binIndex(long deltaSec) {
        for (int i = 0; i < BOUNDS_SEC.length; i++) if (deltaSec <= BOUNDS_SEC[i]) return i;
        return BOUNDS_SEC.length;
    }

    private double avgTimeOfBin(int bin) {
        long low = bin==0?1:BOUNDS_SEC[bin-1];
        long high = bin==BOUNDS_SEC.length?BOUNDS_SEC[BOUNDS_SEC.length-1]:BOUNDS_SEC[bin];
        return (low + high)/2.0;
    }
}
