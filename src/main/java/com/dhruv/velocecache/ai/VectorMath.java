package com.dhruv.velocecache.ai;

import jdk.incubator.vector.FloatVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

public final class VectorMath {
    private static final VectorSpecies<Float> SPECIES = FloatVector.SPECIES_PREFERRED;

    private VectorMath() {}

    public static float dotProduct(float[] a, float[] b) {
        requireSameDimensions(a, b);
        int i = 0;
        int upperBound = SPECIES.loopBound(a.length);
        FloatVector accumulator = FloatVector.zero(SPECIES);
        for (; i < upperBound; i += SPECIES.length()) {
            FloatVector va = FloatVector.fromArray(SPECIES, a, i);
            FloatVector vb = FloatVector.fromArray(SPECIES, b, i);
            accumulator = va.fma(vb, accumulator);
        }
        float sum = accumulator.reduceLanes(VectorOperators.ADD);
        for (; i < a.length; i++) sum += a[i] * b[i];
        return sum;
    }

    public static float[] normalize(float[] raw) {
        float norm = (float) Math.sqrt(dotProduct(raw, raw));
        float[] normalized = new float[raw.length];
        if (norm > 0f) {
            for (int i = 0; i < raw.length; i++) normalized[i] = raw[i] / norm;
        }
        return normalized;
    }

    public static float cosineSimilarity(float[] a, float[] b) {
        requireSameDimensions(a, b);
        float normA = (float) Math.sqrt(dotProduct(a, a));
        float normB = (float) Math.sqrt(dotProduct(b, b));
        if (normA == 0f || normB == 0f) return 0f;
        return dotProduct(a, b) / (normA * normB);
    }

    private static void requireSameDimensions(float[] a, float[] b) {
        if (a.length != b.length) {
            throw new IllegalArgumentException("Vector dimension mismatch: " + a.length + " vs " + b.length);
        }
    }
}
