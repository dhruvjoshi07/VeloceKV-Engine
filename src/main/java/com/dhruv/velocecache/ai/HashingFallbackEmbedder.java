package com.dhruv.velocecache.ai;

import java.util.Locale;
import java.util.regex.Pattern;

public final class HashingFallbackEmbedder implements TextEmbedder {
    private static final int DIMENSIONS = 384;
    private static final Pattern WORDS = Pattern.compile("[\\p{L}\\p{N}]+");

    @Override
    public int dimensions() {
        return DIMENSIONS;
    }

    @Override
    public float[] embed(String text) {
        if (text == null) throw new IllegalArgumentException("text cannot be null");
        float[] vector = new float[DIMENSIONS];
        String normalized = text.toLowerCase(Locale.ROOT);
        var words = WORDS.matcher(normalized);
        String previous = null;
        while (words.find()) {
            String word = words.group();
            addFeature(vector, "w:" + word, 2f);
            if (previous != null) addFeature(vector, "b:" + previous + " " + word, 1.5f);
            addCharacterNgrams(vector, word);
            previous = word;
        }
        return VectorMath.normalize(vector);
    }

    private static void addCharacterNgrams(float[] vector, String word) {
        String padded = "^" + word + "$";
        for (int length = 2; length <= 4; length++) {
            for (int i = 0; i + length <= padded.length(); i++) {
                addFeature(vector, "c:" + padded.substring(i, i + length), 0.25f);
            }
        }
    }

    private static void addFeature(float[] vector, String feature, float weight) {
        int hash = feature.hashCode();
        int index = Math.floorMod(hash, vector.length);
        vector[index] += (hash & 0x80000000) == 0 ? weight : -weight;
    }
}
