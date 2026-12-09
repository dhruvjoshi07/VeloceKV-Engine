package com.dhruv.velocecache.store;

import java.util.Locale;

public enum EvictionPolicy {
    NOEVICTION,
    ALLKEYS_LRU,
    VOLATILE_LRU,
    ALLKEYS_LFU;

    public static EvictionPolicy parse(String value) {
        return switch (value.toLowerCase(Locale.ROOT).replace('-', '_')) {
            case "noeviction" -> NOEVICTION;
            case "allkeys_lru" -> ALLKEYS_LRU;
            case "volatile_lru" -> VOLATILE_LRU;
            case "allkeys_lfu" -> ALLKEYS_LFU;
            default -> throw new IllegalArgumentException("Unsupported eviction policy: " + value);
        };
    }
}
