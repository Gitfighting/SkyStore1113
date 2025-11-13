package org.example.ec;

import java.util.List;

/**
 * Erasure Coding codec abstraction used by the transfer layer.
 * Implementations may use XOR (demo) or Backblaze Reed-Solomon for k+m coding.
 */
public interface ECCodec {
    /**
     * Generate parity shards for the provided ordered data shards.
     *
     * @param k      number of data shards
     * @param m      number of parity shards to produce
     * @param data   ordered list of data shard bytes (size == k)
     * @return ordered list of parity shard bytes (size == m)
     */
    List<byte[]> encode(int k, int m, List<byte[]> data);

    /**
     * Reconstruct a missing data shard using available shards.
     *
     * @param k             number of data shards
     * @param m             number of parity shards
     * @param data          ordered list of data shards; the missing slot is null
     * @param parity        ordered list of parity shards (size == m)
     * @param missingIndex  index of the missing data shard (0..k-1)
     * @return reconstructed bytes for the missing shard, or null if reconstruction is not possible
     */
    byte[] reconstruct(int k, int m, List<byte[]> data, List<byte[]> parity, int missingIndex);

    /**
     * Reconstruct missing shards in-place using the common (k+m) layout expected by most EC libraries.
     * The first k entries are data shards; the last m entries are parity shards. The {@code present}
     * array marks which entries are available. Implementations may pad shards to a common shardSize.
     *
     * @param k         number of data shards
     * @param m         number of parity shards
     * @param shards    array of length k+m; filled with existing shard bytes or zeroed buffers
     * @param present   array of length k+m indicating which shards are present
     * @param shardSize target shard size used for parity math (padding may be applied)
     * @return true if all missing data shards (indices < k) were reconstructed; false otherwise
     */
    default boolean reconstructInPlace(int k, int m, byte[][] shards, boolean[] present, int shardSize) {
        // Default naive implementation using single-missing helper; override in concrete codec for full support.
        int missingCount = 0; int missingIdx = -1;
        for (int i = 0; i < k; i++) if (!present[i]) { missingCount++; missingIdx = i; }
        if (missingCount == 0) return true;
        if (missingCount == 1) {
            // Extract lists for the legacy reconstruct API
            java.util.List<byte[]> data = new java.util.ArrayList<>(k);
            for (int i = 0; i < k; i++) data.add(present[i] ? shards[i] : null);
            java.util.List<byte[]> parity = new java.util.ArrayList<>(m);
            for (int i = 0; i < m; i++) parity.add(shards[k + i]);
            byte[] rebuilt = reconstruct(k, m, data, parity, missingIdx);
            if (rebuilt == null) return false;
            shards[missingIdx] = rebuilt;
            present[missingIdx] = true;
            return true;
        }
        return false;
    }
}
