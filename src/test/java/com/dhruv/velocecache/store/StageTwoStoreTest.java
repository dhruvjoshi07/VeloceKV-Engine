package com.dhruv.velocecache.store;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StageTwoStoreTest {

    @Test
    void expiresKeysPassivelyAndPersistClearsExpiry() throws Exception {
        try (ShardedStore store = new ShardedStore(2)) {
            store.set("short", "lived", System.currentTimeMillis() + 40, false, false);
            assertTrue(store.ttl("short", true) > 0);
            Thread.sleep(70);
            assertEquals(-2, store.ttl("short", false));

            store.set("persistent", "value", System.currentTimeMillis() + 10_000, false, false);
            assertEquals(1, store.persist("persistent"));
            assertEquals(-1, store.ttl("persistent", false));
        }
    }

    @Test
    void enforcesMaxMemoryWithEvictionAndNoEvictionPolicy() {
        try (ShardedStore store = new ShardedStore(4, 65_536, EvictionPolicy.ALLKEYS_LRU)) {
            for (int i = 0; i < 5_000; i++) store.set("key-" + i, "value-" + i);
            assertTrue(store.getUsedMemoryBytes() <= 65_536);
            assertTrue(store.dbSize() < 5_000);
        }
        try (ShardedStore store = new ShardedStore(1, 70, EvictionPolicy.NOEVICTION)) {
            store.set("first", "a");
            assertThrows(OutOfMemoryCommandException.class, () -> store.set("second", "b"));
        }
    }

    @Test
    void volatileLruOnlyEvictsKeysWithExpiration() {
        try (ShardedStore store = new ShardedStore(1, 170, EvictionPolicy.VOLATILE_LRU)) {
            store.set("permanent", "value");
            store.set("temporary", "value", System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(1), false, false);
            store.set("replacement", "value");
            assertEquals("value", store.get("permanent"));
            assertEquals("value", store.get("replacement"));
        }
    }
}
