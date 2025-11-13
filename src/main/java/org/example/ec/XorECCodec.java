package org.example.ec;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Simple XOR parity codec supporting m=0 (disabled) or m=1 (single parity shard).
 * All shards are treated as variable-length; XOR uses the actual lengths present.
 */
public class XorECCodec implements ECCodec {
    @Override
    public List<byte[]> encode(int k, int m, List<byte[]> data) {
        List<byte[]> parity = new ArrayList<>();
        if (m <= 0) return parity;
        int max = data.stream().mapToInt(a -> a.length).max().orElse(0);
        byte[] p = new byte[max];
        for (byte[] d : data) {
            for (int i = 0; i < d.length; i++) p[i] ^= d[i];
        }
        parity.add(p);
        return parity;
    }

    @Override
    public byte[] reconstruct(int k, int m, List<byte[]> data, List<byte[]> parity, int missingIndex) {
        if (m < 1 || parity == null || parity.isEmpty()) return null;
        byte[] parityBytes = parity.get(0);
        int len = parityBytes.length;
        byte[] out = Arrays.copyOf(parityBytes, len);
        for (int i = 0; i < data.size(); i++) {
            if (i == missingIndex) continue;
            byte[] d = data.get(i);
            if (d == null) continue;
            for (int b = 0; b < d.length; b++) out[b] ^= d[b];
        }
        return out;
    }

    @Override
    public boolean reconstructInPlace(int k, int m, byte[][] shards, boolean[] present, int shardSize) {
        if (m != 1) return ECCodec.super.reconstructInPlace(k, m, shards, present, shardSize);
        int missingCount = 0, miss = -1;
        for (int i = 0; i < k; i++) if (!present[i]) { missingCount++; miss = i; }
        if (missingCount == 0) return true;
        if (missingCount > 1) return false;
        byte[] parity = shards[k];
        byte[] out = Arrays.copyOf(parity, parity.length);
        for (int i = 0; i < k; i++) {
            if (i == miss) continue;
            if (!present[i]) return false;
            byte[] d = shards[i];
            for (int b = 0; b < d.length; b++) out[b] ^= d[b];
        }
        shards[miss] = out; present[miss] = true; return true;
    }
}
