package com.dhruv.velocecache.ai;

import com.dhruv.velocecache.store.ShardedStore;

import java.util.List;
import java.util.UUID;

public final class SemanticCacheService implements AutoCloseable {
    private static final String RESPONSE_KEY_PREFIX = "__sem:resp:";

    private final ShardedStore store;
    private final TextEmbedder embedder;
    private final HnswIndex index;

    public SemanticCacheService(ShardedStore store, TextEmbedder embedder) {
        this.store = java.util.Objects.requireNonNull(store);
        this.embedder = java.util.Objects.requireNonNull(embedder);
        if (embedder.dimensions() <= 0) throw new IllegalArgumentException("embedder dimensions must be positive");
        index = new HnswIndex(embedder.dimensions());
    }

    public void set(String prompt, String response, long ttlMillis) {
        if (ttlMillis < 0) throw new IllegalArgumentException("TTL cannot be negative");
        String id = UUID.randomUUID().toString();
        String responseKey = responseKey(id);
        long expiresAt = ttlMillis == 0 ? -1L
                : Math.addExact(System.currentTimeMillis(), ttlMillis);
        float[] embedding = embedder.embed(prompt);
        store.set(responseKey, response, expiresAt, false, false);
        try {
            index.add(id, embedding);
        } catch (RuntimeException failure) {
            store.del(responseKey);
            throw failure;
        }
    }

    public String get(String prompt, float threshold) {
        if (!Float.isFinite(threshold) || threshold < 0f || threshold > 1f) {
            throw new IllegalArgumentException("THRESHOLD must be between 0 and 1");
        }
        List<HnswIndex.SearchResult> matches = index.search(embedder.embed(prompt), 1);
        if (matches.isEmpty() || matches.get(0).score() < threshold) return null;
        String id = matches.get(0).id();
        String response = store.get(responseKey(id));
        if (response == null) index.delete(id);
        return response;
    }

    private static String responseKey(String id) {
        return RESPONSE_KEY_PREFIX + id;
    }

    @Override
    public void close() {
        embedder.close();
    }
}
