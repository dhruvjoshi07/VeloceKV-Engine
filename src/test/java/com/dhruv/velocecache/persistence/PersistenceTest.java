package com.dhruv.velocecache.persistence;

import com.dhruv.velocecache.store.CacheValue;
import com.dhruv.velocecache.store.EvictionPolicy;
import com.dhruv.velocecache.store.EventStream;
import com.dhruv.velocecache.store.ShardedStore;
import com.dhruv.velocecache.store.SkipListZSet;
import com.dhruv.velocecache.store.StreamId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PersistenceTest {
    @TempDir
    Path directory;

    @Test
    void rdbRoundTripsAllValueTypesAndTtl() throws Exception {
        Path snapshotFile = directory.resolve("dump.rdb");
        long expiresAt = System.currentTimeMillis() + 60_000;
        try (ShardedStore source = new ShardedStore(2);
             RdbSnapshotter snapshotter = new RdbSnapshotter(snapshotFile)) {
            source.set("string", "value", expiresAt, false, false);
            source.restore("list", new CacheValue.ListVal(new ArrayDeque<>(List.of("one", "two"))), -1);
            source.restore("hash", new CacheValue.HashVal(new HashMap<>(Map.of("field", "value"))), -1);
            source.restore("set", new CacheValue.SetVal(new HashSet<>(Set.of("member"))), -1);
            SkipListZSet zset = new SkipListZSet();
            zset.add("member", 12.5);
            source.restore("zset", new CacheValue.ZSetVal(zset), -1);
            EventStream stream = new EventStream();
            stream.add("1733740000000-0", Map.of("field", "value"));
            source.restore("stream", new CacheValue.StreamVal(stream), -1);

            snapshotter.save(source);
            try (ShardedStore restored = new ShardedStore(2)) {
                assertTrue(snapshotter.load(restored));
                assertEquals("value", restored.get("string"));
                assertEquals(expiresAt, restored.getExpireAt("string"));
                assertEquals(List.of("one", "two"), restored.lrange("list", 0, -1));
                assertEquals("value", restored.hget("hash", "field"));
                assertEquals(1, restored.sismember("set", "member"));
                assertEquals("member", restored.zrange("zset", 0, 0, false).getFirst());
                assertEquals("value", restored.xrange("stream",
                        new StreamId(0, 0), new StreamId(Long.MAX_VALUE, Long.MAX_VALUE), 0)
                        .getFirst().fields().get("field"));
            }
        }
    }

    @Test
    void rejectsCorruptRdbChecksum() throws Exception {
        Path snapshotFile = directory.resolve("dump.rdb");
        try (ShardedStore store = new ShardedStore(1);
             RdbSnapshotter snapshotter = new RdbSnapshotter(snapshotFile)) {
            store.set("key", "value");
            snapshotter.save(store);
        }
        byte[] bytes = Files.readAllBytes(snapshotFile);
        bytes[10] ^= 0x01;
        Files.write(snapshotFile, bytes);
        try (ShardedStore restored = new ShardedStore(1);
             RdbSnapshotter snapshotter = new RdbSnapshotter(snapshotFile)) {
            assertThrows(IOException.class, () -> snapshotter.load(restored));
        }
    }

    @Test
    void rdbBytesRoundTripAndRejectCorruptionBeforeReplacingState() throws Exception {
        byte[] snapshot;
        try (ShardedStore source = new ShardedStore(1);
             RdbSnapshotter snapshotter = new RdbSnapshotter(directory.resolve("unused.rdb"))) {
            source.set("replicated", "value");
            snapshot = snapshotter.snapshotBytes(source);
        }

        try (ShardedStore restored = new ShardedStore(1);
             RdbSnapshotter snapshotter = new RdbSnapshotter(directory.resolve("unused.rdb"))) {
            restored.set("obsolete", "keep-until-valid-snapshot");
            snapshotter.loadBytes(snapshot, restored);
            assertEquals("value", restored.get("replicated"));
            assertNull(restored.get("obsolete"));

            restored.set("still-present", "value");
            byte[] corrupt = snapshot.clone();
            corrupt[10] ^= 0x01;
            assertThrows(IOException.class, () -> snapshotter.loadBytes(corrupt, restored));
            assertEquals("value", restored.get("still-present"));
        }
    }

    @Test
    void aofReplayAndRewritePreserveCommandOrder() throws Exception {
        Path aofPath = directory.resolve("appendonly.aof");
        try (AofLogger logger = new AofLogger(aofPath)) {
            logger.append(List.of("SET", "old", "value"));
            var rewritten = logger.rewriteAsync(() -> List.of(List.of("SET", "base", "snapshot")));
            logger.append(List.of("SET", "after", "rewrite"));
            rewritten.get(5, TimeUnit.SECONDS);
        }

        List<List<String>> replayed = new ArrayList<>();
        try (AofLogger logger = new AofLogger(aofPath)) {
            logger.replay(replayed::add);
        }
        assertEquals(List.of(List.of("SET", "base", "snapshot"), List.of("SET", "after", "rewrite")), replayed);
        assertFalse(replayed.stream().anyMatch(command -> command.contains("old")));
    }

    @Test
    void replayIgnoresAnIncompleteFinalAofCommand() throws Exception {
        Path aofPath = directory.resolve("truncated.aof");
        try (AofLogger logger = new AofLogger(aofPath)) {
            logger.append(List.of("SET", "complete", "value"));
            logger.append(List.of("SET", "incomplete", "value"));
        }
        byte[] bytes = Files.readAllBytes(aofPath);
        Files.write(aofPath, java.util.Arrays.copyOf(bytes, bytes.length - 4));

        List<List<String>> replayed = new ArrayList<>();
        try (AofLogger logger = new AofLogger(aofPath)) {
            logger.replay(replayed::add);
        }
        assertEquals(List.of(List.of("SET", "complete", "value")), replayed);
    }
}
