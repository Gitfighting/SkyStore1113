package org.example;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simple local in-memory cache with TTL expiration.
 * Not persistent; used to simulate warm/hot tier or metadata cache.
 */
public class DHTStorageManager {
    private static class Entry { final Object value; final long expireAt; Entry(Object v, long e){value=v;expireAt=e;} }
    private final Map<String, Entry> cache = new ConcurrentHashMap<>();

    /** Store a value with TTL millis. TTL<=0 means store without expiry. */
    public void store(String key, Object value, long ttlMillis) {
        Objects.requireNonNull(key);
        long expireAt = ttlMillis > 0 ? (Instant.now().toEpochMilli() + ttlMillis) : 0L;
        cache.put(key, new Entry(value, expireAt));
    }

    /** Load a value if present and not expired; otherwise return empty. */
    public Optional<Object> load(String key) {
        Entry e = cache.get(key);
        if (e == null) return Optional.empty();
        if (e.expireAt > 0 && e.expireAt <= Instant.now().toEpochMilli()) {
            cache.remove(key);
            return Optional.empty();
        }
        return Optional.ofNullable(e.value);
    }

    /** Remove expired entries and return how many were removed. */
    public int cleanupExpired() {
        int removed = 0;
        long now = Instant.now().toEpochMilli();
        for (Map.Entry<String, Entry> me : cache.entrySet()) {
            Entry e = me.getValue();
            if (e.expireAt > 0 && e.expireAt <= now) {
                cache.remove(me.getKey());
                removed++;
            }
        }
        return removed;
    }
}

