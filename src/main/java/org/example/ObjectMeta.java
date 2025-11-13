package org.example;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Metadata describing a stored object and its chunk layout/placement.
 */
public class ObjectMeta implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String objectKey;
    private final long totalSize;
    private final int chunkSize;
    private final int chunkCount;
    private final List<String> chunkKeys;
    private final int replicas; // replication factor (hot data)
    private final int ecK;      // EC data shards (cold data)
    private final int ecM;      // EC parity shards (cold data)
    private final String region; // chosen region tag
    private final long createdAt;
    private final Map<String, List<String>> placement; // chunkKey -> peer addresses
    private final long version; // monotonically increasing version for metadata updates

    /**
     * Create immutable metadata.
     */
    public ObjectMeta(String objectKey, long totalSize, int chunkSize, int chunkCount,
                      List<String> chunkKeys, int replicas, int ecK, int ecM, String region, long createdAt,
                      Map<String, List<String>> placement, long version) {
        this.objectKey = Objects.requireNonNull(objectKey, "objectKey");
        this.totalSize = totalSize;
        this.chunkSize = chunkSize;
        this.chunkCount = chunkCount;
        this.chunkKeys = Collections.unmodifiableList(new ArrayList<>(chunkKeys));
        this.replicas = replicas;
        this.ecK = ecK;
        this.ecM = ecM;
        this.region = region;
        this.createdAt = createdAt;
        this.placement = placement == null ? Collections.emptyMap() : Collections.unmodifiableMap(new HashMap<>(placement));
        this.version = version;
    }

    /** @return object key */
    public String getObjectKey() { return objectKey; }

    /** @return original object size in bytes */
    public long getTotalSize() { return totalSize; }

    /** @return chunk size in bytes */
    public int getChunkSize() { return chunkSize; }

    /** @return number of chunks */
    public int getChunkCount() { return chunkCount; }

    /** @return ordered list of chunk keys */
    public List<String> getChunkKeys() { return chunkKeys; }

    /** @return replication factor */
    public int getReplicas() { return replicas; }

    /** @return EC data shards k */
    public int getEcK() { return ecK; }

    /** @return EC parity shards m */
    public int getEcM() { return ecM; }

    /** @return region tag */
    public String getRegion() { return region; }

    /** @return creation timestamp epoch millis */
    public long getCreatedAt() { return createdAt; }

    /** @return placement mapping (chunkKey -> list of peer addresses) */
    public Map<String, List<String>> getPlacement() { return placement; }

    /** @return metadata version */
    public long getVersion() { return version; }

    /** Builder for ObjectMeta. */
    public static class Builder {
        private String objectKey;
        private long totalSize;
        private int chunkSize;
        private int chunkCount;
        private List<String> chunkKeys = new ArrayList<>();
        private int replicas = 1;
        private int ecK = 0;
        private int ecM = 0;
        private String region = "local";
        private long createdAt = Instant.now().toEpochMilli();
        private Map<String, List<String>> placement = new HashMap<>();
        private long version = 1L;

        public Builder objectKey(String v) { this.objectKey = v; return this; }
        public Builder totalSize(long v) { this.totalSize = v; return this; }
        public Builder chunkSize(int v) { this.chunkSize = v; return this; }
        public Builder chunkCount(int v) { this.chunkCount = v; return this; }
        public Builder chunkKeys(List<String> v) { this.chunkKeys = new ArrayList<>(v); return this; }
        public Builder replicas(int v) { this.replicas = v; return this; }
        public Builder ec(int k, int m) { this.ecK = k; this.ecM = m; return this; }
        public Builder region(String v) { this.region = v; return this; }
        public Builder createdAt(long v) { this.createdAt = v; return this; }
        public Builder placement(Map<String, List<String>> v) { this.placement = new HashMap<>(v); return this; }
        public Builder version(long v) { this.version = v; return this; }
        public ObjectMeta build() { return new ObjectMeta(objectKey, totalSize, chunkSize, chunkCount, chunkKeys, replicas, ecK, ecM, region, createdAt, placement, version); }
    }
}
