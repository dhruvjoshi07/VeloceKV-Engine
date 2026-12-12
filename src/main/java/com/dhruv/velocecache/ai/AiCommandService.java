package com.dhruv.velocecache.ai;

import com.dhruv.velocecache.store.ShardedStore;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public final class AiCommandService implements AutoCloseable {
    private final ConcurrentHashMap<String, HnswIndex> indexes = new ConcurrentHashMap<>();
    private final SemanticCacheService semanticCache;

    public AiCommandService(ShardedStore store, TextEmbedder embedder) {
        semanticCache = new SemanticCacheService(store, embedder);
    }

    public static AiCommandService create(ShardedStore store, Path modelDirectory) throws IOException {
        TextEmbedder embedder = modelDirectory == null
                ? new HashingFallbackEmbedder()
                : new OnnxMiniLmEmbedder(modelDirectory.resolve("all-MiniLM-L6-v2.onnx"),
                        modelDirectory.resolve("vocab.txt"));
        return new AiCommandService(store, embedder);
    }

    public void add(String indexName, String id, float[] vector) {
        if (indexName == null || indexName.isBlank()) throw new IllegalArgumentException("index cannot be empty");
        HnswIndex index = indexes.computeIfAbsent(indexName, ignored -> new HnswIndex(vector.length));
        index.add(id, vector);
    }

    public List<HnswIndex.SearchResult> search(String indexName, int topK, float[] vector) {
        HnswIndex index = indexes.get(indexName);
        if (index == null) return List.of();
        return index.search(vector, topK);
    }

    public boolean delete(String indexName, String id) {
        HnswIndex index = indexes.get(indexName);
        return index != null && index.delete(id);
    }

    public int indexCount() {
        return indexes.size();
    }

    public int indexSize(String indexName) {
        HnswIndex index = indexes.get(indexName);
        return index == null ? 0 : index.size();
    }

    public void semanticSet(String prompt, String response, long ttlMillis) {
        semanticCache.set(prompt, response, ttlMillis);
    }

    public String semanticGet(String prompt, float threshold) {
        return semanticCache.get(prompt, threshold);
    }

    @Override
    public void close() {
        semanticCache.close();
    }
}
