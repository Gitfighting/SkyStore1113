package org.example.ec;

import com.backblaze.erasure.ReedSolomon;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** EC codec powered by Backblaze ReedSolomon. Requires equal shard sizes; pads as needed. */
public class BackblazeECCodec implements ECCodec {
    @Override
    public List<byte[]> encode(int k, int m, List<byte[]> data) {
        List<byte[]> parity = new ArrayList<>();
        if (m <= 0) return parity;
        int shardSize = data.stream().mapToInt(a -> a.length).max().orElse(0);
        byte[][] shards = new byte[k + m][];
        for (int i = 0; i < k; i++) {
            byte[] d = data.get(i);
            shards[i] = Arrays.copyOf(d, shardSize); // pad
        }
        for (int i = 0; i < m; i++) shards[k + i] = new byte[shardSize];
        ReedSolomon rs = ReedSolomon.create(k, m);
        rs.encodeParity(shards, 0, shardSize);
        for (int i = 0; i < m; i++) parity.add(shards[k + i]);
        return parity;
    }

    @Override
    public byte[] reconstruct(int k, int m, List<byte[]> data, List<byte[]> parity, int missingIndex) {
        if (m <= 0 || missingIndex < 0 || missingIndex >= k) return null;
        int shardSize = 0;
        for (byte[] d : data) if (d != null) { shardSize = Math.max(shardSize, d.length); }
        for (byte[] p : parity) shardSize = Math.max(shardSize, p.length);
        if (shardSize == 0) return null;
        byte[][] shards = new byte[k + m][];
        boolean[] present = new boolean[k + m];
        for (int i = 0; i < k; i++) {
            byte[] d = data.get(i);
            if (d != null) {
                shards[i] = Arrays.copyOf(d, shardSize);
                present[i] = true;
            } else {
                shards[i] = new byte[shardSize];
            }
        }
        for (int i = 0; i < m; i++) {
            byte[] p = parity.get(i);
            shards[k + i] = Arrays.copyOf(p, shardSize);
            present[k + i] = true;
        }
        ReedSolomon rs = ReedSolomon.create(k, m);
        rs.decodeMissing(shards, present, 0, shardSize);
        return shards[missingIndex];
    }

    @Override
    public boolean reconstructInPlace(int k, int m, byte[][] shards, boolean[] present, int shardSize) {
        // Use ReedSolomon to decode all missing shards (data or parity); success if all data shards recovered.
        ReedSolomon rs = ReedSolomon.create(k, m);
        rs.decodeMissing(shards, present, 0, shardSize);
        for (int i = 0; i < k; i++) if (!present[i]) return false; // any unrecovered data shard -> failure
        return true;
    }
}
