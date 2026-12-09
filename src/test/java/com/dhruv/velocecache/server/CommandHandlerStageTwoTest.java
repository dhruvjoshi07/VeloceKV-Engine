package com.dhruv.velocecache.server;

import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.store.EvictionPolicy;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommandHandlerStageTwoTest {
    @TempDir
    Path directory;

    @Test
    void multiKeyCommandsFanOutAndKeepMgetArgumentOrder() {
        try (ShardedStore store = new ShardedStore(4)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store));
            assertEquals("+OK\r\n", send(channel, "MSET", "a", "first", "b", "second", "a", "last"));
            assertEquals("*4\r\n$4\r\nlast\r\n$-1\r\n$6\r\nsecond\r\n$4\r\nlast\r\n",
                    send(channel, "MGET", "a", "missing", "b", "a"));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void ttlCommandsAndSetOptionsWorkOverRespHandler() throws Exception {
        try (ShardedStore store = new ShardedStore(2);
             AofLogger logger = new AofLogger(directory.resolve("appendonly.aof"));
             RdbSnapshotter snapshotter = new RdbSnapshotter(directory.resolve("dump.rdb"))) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store, logger, snapshotter));
            assertEquals("+OK\r\n", send(channel, "SET", "key", "value", "PX", "60000", "NX"));
            assertEquals("$-1\r\n", send(channel, "SET", "key", "other", "NX"));
            assertTrue(send(channel, "PTTL", "key").startsWith(":"));
            assertEquals(":1\r\n", send(channel, "PERSIST", "key"));
            assertEquals(":-1\r\n", send(channel, "TTL", "key"));
            assertEquals("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
                    send(channel, "LPUSH", "key", "item"));
            assertEquals("+OK\r\n", send(channel, "SAVE"));
            assertTrue(java.nio.file.Files.exists(directory.resolve("dump.rdb")));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void loggedMutationsReplayIntoAllSupportedStructures() throws Exception {
        Path aofPath = directory.resolve("appendonly.aof");
        try (ShardedStore store = new ShardedStore(2);
             AofLogger logger = new AofLogger(aofPath)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store, logger, null));
            send(channel, "SET", "string", "value", "EX", "60");
            send(channel, "RPUSH", "list", "one", "two");
            send(channel, "HSET", "hash", "field", "value");
            send(channel, "SADD", "set", "member");
            send(channel, "ZADD", "zset", "2.5", "member");
            send(channel, "XADD", "stream", "1733740000000-0", "field", "value");
            channel.finishAndReleaseAll();
        }

        try (ShardedStore restored = new ShardedStore(2);
             AofLogger logger = new AofLogger(aofPath)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(restored));
            logger.replay(command -> {
                channel.writeInbound(command);
                ByteBuf response = channel.readOutbound();
                if (response == null) throw new IllegalStateException("Missing response during AOF replay");
                response.release();
            });
            assertEquals("value", restored.get("string"));
            assertEquals(List.of("one", "two"), restored.lrange("list", 0, -1));
            assertEquals("value", restored.hget("hash", "field"));
            assertEquals(1, restored.sismember("set", "member"));
            assertEquals("member", restored.zrange("zset", 0, 0, false).getFirst());
            assertEquals("value", restored.xrange("stream",
                    new com.dhruv.velocecache.store.StreamId(0, 0),
                    new com.dhruv.velocecache.store.StreamId(Long.MAX_VALUE, Long.MAX_VALUE), 0)
                    .getFirst().fields().get("field"));
            assertTrue(restored.getExpireAt("string") > System.currentTimeMillis());
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void evictionIsLoggedAndNoEvictionReturnsRedisOomError() throws Exception {
        Path aofPath = directory.resolve("evictions.aof");
        try (ShardedStore store = new ShardedStore(1, 100, EvictionPolicy.ALLKEYS_LRU);
             AofLogger logger = new AofLogger(aofPath)) {
            store.setEvictionListener(key -> logger.append(List.of("DEL", key)));
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store, logger, null));
            assertEquals("+OK\r\n", send(channel, "SET", "first", "one"));
            assertEquals("+OK\r\n", send(channel, "SET", "second", "two"));
            assertEquals(1, store.dbSize());
            channel.finishAndReleaseAll();
        }
        try (ShardedStore restored = new ShardedStore(1);
             AofLogger logger = new AofLogger(aofPath)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(restored));
            logger.replay(command -> {
                channel.writeInbound(command);
                ByteBuf response = channel.readOutbound();
                if (response == null) throw new IllegalStateException("Missing response during AOF replay");
                response.release();
            });
            assertEquals(1, restored.dbSize());
            assertEquals("two", restored.get("second"));
            channel.finishAndReleaseAll();
        }

        try (ShardedStore store = new ShardedStore(1, 70, EvictionPolicy.NOEVICTION)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store));
            send(channel, "SET", "first", "a");
            assertEquals("-OOM command not allowed when used memory > 'maxmemory'\r\n",
                    send(channel, "SET", "second", "b"));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void aofRewriteReconstructsStreamEntries() throws Exception {
        Path aofPath = directory.resolve("stream-rewrite.aof");
        try (ShardedStore store = new ShardedStore(1);
             AofLogger logger = new AofLogger(aofPath)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store, logger, null));
            send(channel, "XADD", "stream", "1733740000000-0", "field", "value");
            assertEquals("+Background append only file rewriting started\r\n", send(channel, "BGREWRITEAOF"));
            channel.finishAndReleaseAll();
        }

        try (AofLogger logger = new AofLogger(aofPath)) {
            List<List<String>> commands = new java.util.ArrayList<>();
            logger.replay(commands::add);
            assertEquals(List.of(
                    List.of("FLUSHALL"),
                    List.of("XADD", "stream", "1733740000000-0", "field", "value")), commands);
        }
    }

    @Test
    void emptyAofRewriteKeepsAnExplicitRecoveryBaseline() throws Exception {
        Path aofPath = directory.resolve("empty-rewrite.aof");
        try (ShardedStore store = new ShardedStore(1);
             AofLogger logger = new AofLogger(aofPath)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store, logger, null));
            assertEquals("+Background append only file rewriting started\r\n", send(channel, "BGREWRITEAOF"));
            channel.finishAndReleaseAll();
        }

        try (AofLogger logger = new AofLogger(aofPath)) {
            List<List<String>> commands = new java.util.ArrayList<>();
            logger.replay(commands::add);
            assertEquals(List.of(List.of("FLUSHALL")), commands);
        }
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
}
