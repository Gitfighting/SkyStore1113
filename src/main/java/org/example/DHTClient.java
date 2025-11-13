package org.example;

import net.tomp2p.dht.PeerDHT;
import net.tomp2p.dht.FutureGet;
import net.tomp2p.dht.FuturePut;
import net.tomp2p.dht.FutureRemove;
import net.tomp2p.dht.GetBuilder;
import net.tomp2p.dht.PutBuilder;
import net.tomp2p.dht.RemoveBuilder;
import net.tomp2p.peers.Number160;
import net.tomp2p.storage.Data;
import net.tomp2p.futures.BaseFutureAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Provides put/get/delete operations on the DHT, wrapping TomP2P futures into {@link CompletionStage}.
 */
public class DHTClient {
    private static final Logger LOG = LoggerFactory.getLogger(DHTClient.class);

    private static final Number160 CONTENT_KEY = Number160.createHash("content");

    private final PeerDHT peer;

    /**
     * @param peer underlying peer to use for operations
     */
    public DHTClient(PeerDHT peer) {
        this.peer = Objects.requireNonNull(peer, "peer");
    }

    /**
     * Stores a value for a given string key in a domain (optional) asynchronously.
     *
     * @param key       application key string
     * @param domain    optional domain (nullable)
     * @param value     serializable value
     * @return future completing when put is done
     */
    public CompletionStage<Void> put(String key, String domain, Object value) {
        Number160 locationKey = Number160.createHash(key);
        Number160 domainKey = domain != null ? Number160.createHash(domain) : null;
        LOG.info("PUT key={} domain={} valueType={}", key, domain, value.getClass().getSimpleName());
        CompletableFuture<Void> cf = new CompletableFuture<>();
        try {
            Data data = (value instanceof byte[]) ? new Data((byte[]) value) : new Data(value);
            PutBuilder builder = peer.put(locationKey).data(CONTENT_KEY, data);
            if (domainKey != null) {
                builder = builder.domainKey(domainKey);
            }
            builder.start().addListener(new BaseFutureAdapter<FuturePut>() {
                @Override
                public void operationComplete(FuturePut future) {
                    if (future.isSuccess()) {
                        cf.complete(null);
                    } else {
                        cf.completeExceptionally(new RuntimeException(future.failedReason()));
                    }
                }
            });
        } catch (IOException e) {
            cf.completeExceptionally(e);
        }
        return cf;
    }

    /**
     * Fetches a value for the given key and domain.
     *
     * @param key    key string
     * @param domain optional domain
     * @return future with the object or null if not found
     */
    public CompletionStage<Object> get(String key, String domain) {
        Number160 locationKey = Number160.createHash(key);
        Number160 domainKey = domain != null ? Number160.createHash(domain) : null;
        LOG.info("GET key={} domain={}", key, domain);
        CompletableFuture<Object> cf = new CompletableFuture<>();
        GetBuilder builder = peer.get(locationKey).contentKey(CONTENT_KEY); // or .all()
        if (domainKey != null) {
            builder = builder.domainKey(domainKey);
        }
        builder.start().addListener(new BaseFutureAdapter<FutureGet>() {
            @Override
            public void operationComplete(FutureGet future) {
                try {
                    Data d = future.data();
                    if (!future.isSuccess() || d == null) {
                        cf.complete(null);
                        return;
                    }
                    Object obj = null;
                    try {
                        obj = d.object();
                    } catch (Exception ignore) {
                        /* fall back */
                    }
                    if (obj != null) {
                        cf.complete(obj);
                    } else {
                        cf.complete(d.toBytes());
                    }
                } catch (Exception e) {
                    cf.completeExceptionally(e);
                }
            }
        });
        return cf;
    }

    /**
     * Deletes a value using TomP2P remove operation.
     *
     * @param key    key string
     * @param domain optional domain
     * @return future signaling completion
     */
    public CompletionStage<Void> delete(String key, String domain) {
        Number160 locationKey = Number160.createHash(key);
        Number160 domainKey = domain != null ? Number160.createHash(domain) : null;
        LOG.info("DEL key={} domain={}", key, domain);
        CompletableFuture<Void> cf = new CompletableFuture<>();
        RemoveBuilder builder = peer.remove(locationKey).contentKey(CONTENT_KEY);
        if (domainKey != null) {
            builder = builder.domainKey(domainKey);
        }
        builder.start().addListener(new BaseFutureAdapter<FutureRemove>() {
            @Override
            public void operationComplete(FutureRemove future) {
                if (future.isSuccess()) {
                    cf.complete(null);
                } else {
                    cf.completeExceptionally(new RuntimeException(future.failedReason()));
                }
            }
        });
        return cf;
    }
}
