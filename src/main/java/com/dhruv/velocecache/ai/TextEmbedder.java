package com.dhruv.velocecache.ai;

public interface TextEmbedder extends AutoCloseable {
    int dimensions();

    float[] embed(String text);

    @Override
    default void close() {}
}
