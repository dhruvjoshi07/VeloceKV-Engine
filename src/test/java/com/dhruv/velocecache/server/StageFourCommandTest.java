package com.dhruv.velocecache.server;

import com.dhruv.velocecache.store.ShardedStore;
import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StageFourCommandTest {
    @Test
    void watchAbortsAndExecReturnsQueuedCommandResponses() {
        try (ShardedStore store = new ShardedStore(2)) {
            EmbeddedChannel first = new EmbeddedChannel(new CommandHandler(store));
            EmbeddedChannel second = new EmbeddedChannel(new CommandHandler(store));
            assertEquals("+OK\r\n", send(first, "WATCH", "balance"));
            assertEquals("+OK\r\n", send(first, "MULTI"));
            assertEquals("+QUEUED\r\n", send(first, "INCR", "balance"));
            assertEquals("+OK\r\n", send(second, "SET", "balance", "500"));
            assertEquals("*-1\r\n", send(first, "EXEC"));

            assertEquals("+OK\r\n", send(first, "MULTI"));
            assertEquals("+QUEUED\r\n", send(first, "INCR", "balance"));
            assertEquals("+QUEUED\r\n", send(first, "SET", "result", "done"));
            assertEquals("*2\r\n:501\r\n+OK\r\n", send(first, "EXEC"));
            assertEquals("done", store.get("result"));
            first.finishAndReleaseAll();
            second.finishAndReleaseAll();
        }
    }

    @Test
    void pubSubDeliversToSharedSubscribersAndCleansUpDisconnectedChannels() {
        try (ShardedStore store = new ShardedStore(1)) {
            PubSubBroker broker = new PubSubBroker();
            EmbeddedChannel first = new EmbeddedChannel(new CommandHandler(store, null, null, broker));
            EmbeddedChannel second = new EmbeddedChannel(new CommandHandler(store, null, null, broker));
            EmbeddedChannel publisher = new EmbeddedChannel(new CommandHandler(store, null, null, broker));

            assertEquals("*3\r\n$9\r\nsubscribe\r\n$9\r\nevents:ai\r\n:1\r\n",
                    send(first, "SUBSCRIBE", "events:ai"));
            assertEquals("*3\r\n$9\r\nsubscribe\r\n$9\r\nevents:ai\r\n:1\r\n",
                    send(second, "SUBSCRIBE", "events:ai"));
            assertEquals(":2\r\n", send(publisher, "PUBLISH", "events:ai", "hello"));
            String message = "*3\r\n$7\r\nmessage\r\n$9\r\nevents:ai\r\n$5\r\nhello\r\n";
            assertEquals(message, receive(first));
            assertEquals(message, receive(second));

            assertEquals("*3\r\n$11\r\nunsubscribe\r\n$9\r\nevents:ai\r\n:0\r\n",
                    send(first, "UNSUBSCRIBE", "events:ai"));
            second.finishAndReleaseAll();
            assertEquals(0, broker.subscriberCount("events:ai"));
            assertEquals(":0\r\n", send(publisher, "PUBLISH", "events:ai", "after-disconnect"));

            first.finishAndReleaseAll();
            publisher.finishAndReleaseAll();
        }
    }

    @Test
    void streamsSupportRangeReadAutoIdsAndWrongTypeErrors() {
        try (ShardedStore store = new ShardedStore(2)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store));
            assertEquals("$6\r\n1000-0\r\n", send(channel, "XADD", "logs", "1000-0", "level", "INFO", "msg", "hello"));
            assertEquals("$6\r\n1001-0\r\n", send(channel, "XADD", "logs", "1001-0", "level", "WARN", "msg", "bye"));
            assertEquals(":2\r\n", send(channel, "XLEN", "logs"));
            assertEquals("*1\r\n*2\r\n$6\r\n1000-0\r\n*4\r\n$5\r\nlevel\r\n$4\r\nINFO\r\n$3\r\nmsg\r\n$5\r\nhello\r\n",
                    send(channel, "XRANGE", "logs", "-", "+", "COUNT", "1"));
            assertEquals("*1\r\n*2\r\n$4\r\nlogs\r\n*1\r\n*2\r\n$6\r\n1001-0\r\n*4\r\n$5\r\nlevel\r\n$4\r\nWARN\r\n$3\r\nmsg\r\n$3\r\nbye\r\n",
                    send(channel, "XREAD", "STREAMS", "logs", "1000-0"));

            String firstAutoId = send(channel, "XADD", "auto", "*", "field", "value");
            String secondAutoId = send(channel, "XADD", "auto", "*", "field", "value");
            assertTrue(firstAutoId.compareTo(secondAutoId) < 0);

            assertEquals("+OK\r\n", send(channel, "SET", "not-a-stream", "value"));
            assertEquals("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
                    send(channel, "XADD", "not-a-stream", "*", "field", "value"));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void discardClearsQueuedCommandsAndTransactionState() {
        try (ShardedStore store = new ShardedStore(1)) {
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store));
            assertEquals("+OK\r\n", send(channel, "MULTI"));
            assertEquals("+QUEUED\r\n", send(channel, "SET", "discarded", "value"));
            assertEquals("+OK\r\n", send(channel, "DISCARD"));
            assertEquals("$-1\r\n", send(channel, "GET", "discarded"));
            assertEquals("-ERR EXEC without MULTI\r\n", send(channel, "EXEC"));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void pubSubModeRestrictsCommandsAndAllowsPing() {
        try (ShardedStore store = new ShardedStore(1)) {
            PubSubBroker broker = new PubSubBroker();
            EmbeddedChannel channel = new EmbeddedChannel(new CommandHandler(store, null, null, broker));
            assertEquals("*3\r\n$9\r\nsubscribe\r\n$5\r\ntopic\r\n:1\r\n", send(channel, "SUBSCRIBE", "topic"));
            assertEquals("*2\r\n$4\r\npong\r\n$2\r\nok\r\n", send(channel, "PING", "ok"));
            assertEquals("-ERR Can't execute 'SET': only (P|S)SUBSCRIBE, UNSUBSCRIBE, PING, QUIT allowed in this context\r\n",
                    send(channel, "SET", "key", "value"));
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void pingRemainsResponsiveWhileAnotherConnectionWaitsForCommandWork() {
        try (ShardedStore store = new ShardedStore(1)) {
            Queue<Runnable> pendingWork = new ArrayDeque<>();
            Executor delayedExecutor = pendingWork::add;
            EmbeddedChannel client = new EmbeddedChannel(
                    new CommandHandler(store, null, null, new PubSubBroker(), delayedExecutor));
            EmbeddedChannel probe = new EmbeddedChannel(
                    new CommandHandler(store, null, null, new PubSubBroker(), delayedExecutor));

            client.writeInbound(List.of("SET", "key", "value"));
            assertEquals(1, pendingWork.size());
            assertNull(client.readOutbound());
            assertEquals("+PONG\r\n", send(probe, "PING"));

            pendingWork.remove().run();
            client.runPendingTasks();
            assertEquals("+OK\r\n", receive(client));
            client.finishAndReleaseAll();
            probe.finishAndReleaseAll();
        }
    }

    @Test
    void rejectedCommandWorkReturnsAnErrorAndKeepsConnectionUsable() {
        try (ShardedStore store = new ShardedStore(1)) {
            Executor rejectedExecutor = command -> {
                throw new RejectedExecutionException("executor stopped");
            };
            EmbeddedChannel channel = new EmbeddedChannel(
                    new CommandHandler(store, null, null, new PubSubBroker(), rejectedExecutor));

            assertEquals("-ERR executor stopped\r\n", send(channel, "SET", "key", "value"));
            assertEquals("+PONG\r\n", send(channel, "PING"));
            channel.finishAndReleaseAll();
        }
    }

    private static String send(EmbeddedChannel channel, String... command) {
        channel.writeInbound(List.of(command));
        return receive(channel);
    }

    private static String receive(EmbeddedChannel channel) {
        ByteBuf response = channel.readOutbound();
        if (response == null) throw new AssertionError("Command produced no response");
        try {
            return response.toString(StandardCharsets.UTF_8);
        } finally {
            response.release();
        }
    }
}
