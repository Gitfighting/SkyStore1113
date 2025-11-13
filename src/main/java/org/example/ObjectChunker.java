package org.example;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Utility to split a byte[] into fixed-size chunks and combine them back.
 */
public class ObjectChunker {
    private final int chunkSize;

    private ObjectChunker(int chunkSize) {
        if (chunkSize <= 0) throw new IllegalArgumentException("chunkSize must be > 0");
        this.chunkSize = chunkSize;
    }

    /**
     * Create a chunker with default 512KB chunk size.
     */
    public static ObjectChunker defaultChunker() { return new ObjectChunker(512 * 1024); }

    /**
     * Create a chunker with a custom chunk size.
     */
    public static ObjectChunker withChunkSize(int chunkSize) { return new ObjectChunker(chunkSize); }

    /**
     * Split the payload into chunks of configured size.
     * @param payload bytes to split
     * @return list of chunks in order
     */
    public List<byte[]> split(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        List<byte[]> out = new ArrayList<>();
        for (int pos = 0; pos < payload.length; pos += chunkSize) {
            int len = Math.min(chunkSize, payload.length - pos);
            byte[] c = new byte[len];
            System.arraycopy(payload, pos, c, 0, len);
            out.add(c);
        }
        return out;
    }

    /**
     * Combine chunks back into a single byte array.
     */
    public byte[] combine(List<byte[]> chunks) {
        Objects.requireNonNull(chunks, "chunks");
        int total = chunks.stream().mapToInt(a -> a.length).sum();
        ByteArrayOutputStream bos = new ByteArrayOutputStream(total);
        for (byte[] c : chunks) bos.write(c, 0, c.length);
        return bos.toByteArray();
    }

    /** @return configured chunk size */
    public int chunkSize() { return chunkSize; }
}
