package com.dhruv.velocecache.store;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class ShardedStoreTest {

    @Test
    void setGetDeleteAndExists() {
        ShardedStore store = new ShardedStore(4);

        store.set("name", "Veloce");

        assertEquals("Veloce", store.get("name"));
        assertEquals(1, store.exists("name"));
        assertEquals(1, store.del("name"));
        assertEquals(0, store.del("name"));
        assertNull(store.get("name"));
        assertEquals(0, store.dbSize());
    }

    @Test
    void incrementAndDecrement() {
        ShardedStore store = new ShardedStore(4);

        assertEquals(1L, store.incrBy("counter", 1));
        assertEquals(3L, store.incrBy("counter", 2));
        assertEquals(1L, store.incrBy("counter", -2));
    }

    @Test
    void flushClearsKeysAndRoundsShardCountUp() {
        ShardedStore store = new ShardedStore(3);

        store.set("a", "1");
        store.set("b", "2");
        store.flushAll();

        assertEquals(4, store.getShardCount());
        assertEquals(0, store.dbSize());
    }

    @Test
    void listCommands() {
        ShardedStore store = new ShardedStore(4);

        assertEquals(2, store.push("list", true, List.of("b", "a")));
        assertEquals("a", store.pop("list", true));
        assertEquals("b", store.pop("list", false));
        assertEquals(0, store.llen("list"));
    }

    @Test
    void hashCommands() {
        ShardedStore store = new ShardedStore(4);
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("name", "alice");
        fields.put("role", "admin");

        assertEquals(2, store.hset("user", fields));
        assertEquals("alice", store.hget("user", "name"));
        List<String> hashEntries = store.hgetall("user");
        assertEquals(4, hashEntries.size());
        assertTrue(hashEntries.contains("name"));
        assertTrue(hashEntries.contains("alice"));
        assertTrue(hashEntries.contains("role"));
        assertTrue(hashEntries.contains("admin"));
        assertEquals(1, store.hdel("user", List.of("role")));
    }

    @Test
    void setCommands() {
        ShardedStore store = new ShardedStore(4);

        assertEquals(2, store.sadd("tags", List.of("java", "redis")));
        assertEquals(0, store.sadd("tags", List.of("java")));
        assertEquals(1, store.sismember("tags", "java"));
        assertEquals(1, store.srem("tags", List.of("redis")));
        assertEquals(List.of("java"), store.smembers("tags"));
    }

    @Test
    void zsetCommands() {
        ShardedStore store = new ShardedStore(4);
        Map<String, Double> entries = new LinkedHashMap<>();
        entries.put("alice", 1200d);
        entries.put("bob", 2500d);
        entries.put("charlie", 1800d);

        assertEquals(3, store.zadd("leaderboard", entries));
        assertEquals(List.of("alice", "charlie", "bob"), store.zrange("leaderboard", 0, -1, false));
        assertEquals("2500", store.zscore("leaderboard", "bob"));
        assertEquals(2L, store.zrank("leaderboard", "bob"));
        assertEquals(1, store.zrem("leaderboard", List.of("charlie")));
    }

    @Test
    void wrongTypeOperationsAreRejected() {
        ShardedStore store = new ShardedStore(4);
        store.set("key", "value");

        assertThrows(WrongTypeException.class, () -> store.push("key", true, List.of("item")));
        assertThrows(WrongTypeException.class, () -> store.hget("key", "field"));
        assertThrows(WrongTypeException.class, () -> store.smembers("key"));
        assertThrows(WrongTypeException.class, () -> store.zrange("key", 0, -1, false));
        assertThrows(NumberFormatException.class, () -> store.incrBy("key", 1));
    }

    @Test
    void leftPushUsesAppendOptimizedOffHeapEncodingWithoutChangingListOrder() {
        try (ShardedStore store = new ShardedStore(1)) {
            assertEquals(2, store.push("list", true, List.of("a", "b")));
            assertEquals(3, store.push("list", true, List.of("c")));
            assertEquals(4, store.push("list", false, List.of("d")));
            assertEquals(List.of("c", "b", "a", "d"), store.lrange("list", 0, -1));
            assertEquals("c", store.pop("list", true));
            assertEquals(List.of("b", "a", "d"), store.lrange("list", 0, -1));
        }
    }

    @Test
    void rightPushUsesAppendOptimizedEncodingAndPreservesOrderAcrossDirectionChanges() {
        try (ShardedStore store = new ShardedStore(1)) {
            assertEquals(2, store.push("list", true, List.of("b", "a")));
            assertEquals(4, store.push("list", false, List.of("c", "d")));
            assertEquals(List.of("a", "b", "c", "d"), store.lrange("list", 0, -1));
            assertEquals(6, store.push("list", true, List.of("x", "y")));
            assertEquals(7, store.push("list", false, List.of("e")));
            assertEquals(List.of("y", "x", "a", "b", "c", "d", "e"), store.lrange("list", 0, -1));
        }
    }

    @Test
    void repeatedLeftPushesScaleWithoutReencodingTheEntireList() {
        try (ShardedStore store = new ShardedStore(1)) {
            for (int i = 0; i < 20_000; i++) store.push("mylist", true, List.of("x"));
            assertEquals(20_000, store.llen("mylist"));
            assertEquals(List.of("x", "x", "x"), store.lrange("mylist", 0, 2));
            assertEquals(0, store.pop("mylist", true).compareTo("x"));
        }
    }
}
