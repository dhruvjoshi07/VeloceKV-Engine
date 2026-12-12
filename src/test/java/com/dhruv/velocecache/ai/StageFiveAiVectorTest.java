package com.dhruv.velocecache.ai;

import com.dhruv.velocecache.server.CommandHandler;
import com.dhruv.velocecache.server.PubSubBroker;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StageFiveAiVectorTest {
    @Test
    void vectorMathMatchesScalarResultsForAlignedAndTailDimensions() {
        Random random = new Random(41);
        for (int dimension : List.of(384, 387)) {
            float[] left = new float[dimension];
            float[] right = new float[dimension];
            for (int i = 0; i < dimension; i++) {
                left[i] = random.nextFloat() - 0.5f;
                right[i] = random.nextFloat() - 0.5f;
            }
            double dot = 0;
            double leftNorm = 0;
            double rightNorm = 0;
            for (int i = 0; i < dimension; i++) {
                dot += (double) left[i] * right[i];
                leftNorm += (double) left[i] * left[i];
                rightNorm += (double) right[i] * right[i];
            }

            assertEquals((float) dot, VectorMath.dotProduct(left, right), 1e-5f);
            assertEquals((float) (dot / Math.sqrt(leftNorm * rightNorm)),
                    VectorMath.cosineSimilarity(left, right), 1e-5f);
        }
        assertThrows(IllegalArgumentException.class, () -> VectorMath.dotProduct(new float[2], new float[3]));
    }

    @Test
    void zeroVectorsNormalizeSafelyAndHaveZeroCosineSimilarity() {
        float[] zero = VectorMath.normalize(new float[387]);
        assertEquals(0f, VectorMath.dotProduct(zero, zero));
        assertEquals(0f, VectorMath.cosineSimilarity(zero, new float[387]));
    }

    @Test
    void hnswSearchMaintainsRecallAndSupportsSoftDeleteAndReplacement() {
        Random random = new Random(99);
        int count = 5_000;
        int dimensions = 128;
        List<float[]> vectors = new ArrayList<>(count);
        HnswIndex index = new HnswIndex(dimensions);
        for (int i = 0; i < count; i++) {
            float[] vector = randomVector(random, dimensions);
            vectors.add(vector);
            index.add(Integer.toString(i), vector);
        }

        int hits = 0;
        int total = 0;
        long queryNanos = 0;
        for (int queryNumber = 0; queryNumber < 50; queryNumber++) {
            float[] query = randomVector(random, dimensions);
            List<Integer> exact = new ArrayList<>(count);
            for (int i = 0; i < count; i++) exact.add(i);
            exact.sort(Comparator.comparingDouble(
                    (Integer id) -> VectorMath.cosineSimilarity(query, vectors.get(id))).reversed());
            long start = System.nanoTime();
            List<HnswIndex.SearchResult> found = index.search(query, 5);
            queryNanos += System.nanoTime() - start;
            for (HnswIndex.SearchResult result : found) {
                if (exact.subList(0, 5).contains(Integer.parseInt(result.id()))) hits++;
                total++;
            }
        }

        double recall = (double) hits / total;
        double averageMillis = queryNanos / 50_000_000.0;
        assertTrue(recall >= 0.90, "recall@5 was " + recall);
        assertTrue(averageMillis < 3.0, "average query latency was " + averageMillis + "ms");
        assertTrue(index.delete("0"));
        assertFalse(index.delete("0"));
        index.add("1", vectors.get(1));
        assertEquals(4_999, index.size());
    }

    @Test
    void vectorAndSemanticCommandsReturnExpectedRespAndHonorTtl() throws Exception {
        try (ShardedStore store = new ShardedStore(2);
             AiCommandService ai = new AiCommandService(store, new KeywordEmbedder())) {
            EmbeddedChannel channel = new EmbeddedChannel(
                    new CommandHandler(store, null, null, new PubSubBroker(), ai, Runnable::run));
            assertEquals(":1\r\n", send(channel, "VADD", "products", "one", "1", "0", "0"));
            assertEquals(":1\r\n", send(channel, "VADD", "products", "two", "0", "1", "0"));
            assertEquals("*2\r\n$3\r\none\r\n$6\r\n1.0000\r\n",
                    send(channel, "VSEARCH", "products", "1", "1", "0", "0"));
            assertEquals(":1\r\n", send(channel, "VDEL", "products", "one"));
            assertEquals(":0\r\n", send(channel, "VDEL", "products", "one"));

            assertEquals("+OK\r\n", send(channel, "SEMANTIC.SET",
                    "how do I reset my password", "Use the reset link"));
            assertEquals("$18\r\nUse the reset link\r\n",
                    send(channel, "SEMANTIC.GET", "I need to reset my password"));
            assertEquals("$-1\r\n", send(channel, "SEMANTIC.GET", "weather forecast"));

            assertEquals("+OK\r\n", send(channel, "SEMANTIC.SET", "expire this entry", "temporary", "EX", "1"));
            Thread.sleep(1_100);
            assertEquals("$-1\r\n", send(channel, "SEMANTIC.GET", "expire this entry"));
            assertNull(store.get("__sem:resp:missing"));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void hashingFallbackIsDeterministicAndNormalized() {
        HashingFallbackEmbedder embedder = new HashingFallbackEmbedder();
        float[] first = embedder.embed("Cache this phrase");
        float[] second = embedder.embed("Cache this phrase");
        assertEquals(384, first.length);
        assertEquals(1f, VectorMath.dotProduct(first, first), 1e-5f);
        assertEquals(1f, VectorMath.dotProduct(first, second), 1e-5f);
    }

    @Test
    void replacingOnlyVectorIdKeepsTheNewVectorSearchable() {
        HnswIndex index = new HnswIndex(3);
        index.add("item", new float[]{1, 0, 0});
        index.add("item", new float[]{0, 1, 0});
        List<HnswIndex.SearchResult> results = index.search(new float[]{0, 1, 0}, 1);
        assertEquals(1, results.size());
        assertEquals("item", results.get(0).id());
        assertEquals(1f, results.get(0).score(), 1e-5f);
        assertEquals(1, index.size());
    }

    @Test
    void hnswRejectsInvalidDimensionsAndNonFiniteVectorValues() {
        HnswIndex index = new HnswIndex(2);
        assertThrows(IllegalArgumentException.class, () -> index.add("bad", new float[]{1}));
        assertThrows(IllegalArgumentException.class, () -> index.add("bad", new float[]{Float.NaN, 0}));
        assertThrows(IllegalArgumentException.class, () -> index.search(new float[]{1, 0}, -1));
    }

    @Test
    void semanticCacheRejectsThresholdsOutsideSupportedRange() {
        try (ShardedStore store = new ShardedStore(1);
             SemanticCacheService cache = new SemanticCacheService(store, new KeywordEmbedder())) {
            assertThrows(IllegalArgumentException.class, () -> cache.get("query", -0.1f));
            assertThrows(IllegalArgumentException.class, () -> cache.get("query", 1.1f));
            assertThrows(IllegalArgumentException.class, () -> cache.get("query", Float.NaN));
        }
    }

    private static float[] randomVector(Random random, int dimensions) {
        float[] vector = new float[dimensions];
        for (int i = 0; i < dimensions; i++) vector[i] = (float) random.nextGaussian();
        return vector;
    }

    private static String send(EmbeddedChannel channel, String... command) {
        channel.writeInbound(List.of(command));
        ByteBuf response = channel.readOutbound();
        if (response == null) throw new AssertionError("Command produced no response");
        try {
            return response.toString(StandardCharsets.UTF_8);
        } finally {
            response.release();
        }
    }

    private static final class KeywordEmbedder implements TextEmbedder {
        @Override
        public int dimensions() {
            return 3;
        }

        @Override
        public float[] embed(String text) {
            String normalized = text.toLowerCase(java.util.Locale.ROOT);
            if (normalized.contains("password")) return new float[]{1, 0, 0};
            if (normalized.contains("expire")) return new float[]{0, 1, 0};
            return new float[]{0, 0, 1};
        }
    }
}
