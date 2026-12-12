package com.dhruv.velocecache.cluster;

import com.dhruv.velocecache.ai.AiCommandService;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.protocol.RespDecoder;
import com.dhruv.velocecache.server.CommandHandler;
import com.dhruv.velocecache.server.PubSubBroker;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StageSixClusterTest {
    @TempDir
    Path directory;

    @Test
    void partialResyncReplaysOnlyFramesAfterRequestedOffset() {
        ReplicationBacklog backlog = new ReplicationBacklog();
        backlog.append(List.of("SET", "first", "one"));
        backlog.append(List.of("SET", "second", "two"));
        EmbeddedChannel channel = new EmbeddedChannel(new ChannelInboundHandlerAdapter());
        try {
            assertFalse(backlog.partialResync(channel.pipeline().firstContext(), "wrong-run-id", 1));
            assertTrue(backlog.partialResync(channel.pipeline().firstContext(), backlog.masterRunId(), 1));

            ByteBuf continuation = channel.readOutbound();
            try {
                assertTrue(continuation.toString(StandardCharsets.US_ASCII)
                        .contains("+CONTINUE " + backlog.masterRunId()));
            } finally {
                continuation.release();
            }
            ByteBuf replayed = channel.readOutbound();
            try {
                String frame = replayed.toString(StandardCharsets.UTF_8);
                assertTrue(frame.contains("second"));
                assertFalse(frame.contains("first"));
            } finally {
                replayed.release();
            }
            assertEquals(1, backlog.replicaCount());
        } finally {
            backlog.removeReplica(channel);
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void fullSyncReplicatesWritesAndReplicasRejectClientMutations() throws Exception {
        int masterPort = freePort();
        int replicaPort = freePort();
        try (Node master = startNode("master", masterPort, List.of(), 4_000);
             Node replica = startNode("replica", replicaPort, List.of(), 4_000)) {
            master.store.set("before-sync", "snapshot-value");
            replica.replication.replicateOf("127.0.0.1", masterPort);
            await(() -> "snapshot-value".equals(replica.store.get("before-sync")), 5_000);

            try (RespClient client = new RespClient(masterPort)) {
                assertEquals("+OK\r\n", client.command("SET", "key", "value"));
                assertEquals("+OK\r\n", client.command("SET", "ttl-key", "value", "EX", "60"));
                assertEquals(":1\r\n", client.command("LPUSH", "list", "item"));
                assertEquals(":1\r\n", client.command("HSET", "hash", "field", "value"));
                assertEquals(":1\r\n", client.command("SADD", "set", "member"));
                assertEquals(":1\r\n", client.command("ZADD", "zset", "1", "member"));
                assertEquals(":1\r\n", client.command("VADD", "vectors", "id", "1", "0", "0"));
                assertTrue(client.command("XADD", "stream", "*", "field", "value").startsWith("$"));
            }
            try (RespClient client = new RespClient(replicaPort)) {
                assertEquals("-READONLY You can't write against a read only replica\r\n",
                        client.command("SET", "blocked", "value"));
            }

            await(() -> "value".equals(replica.store.get("key"))
                    && "value".equals(replica.store.get("ttl-key"))
                    && replica.store.getExpireAt("ttl-key") == master.store.getExpireAt("ttl-key")
                    && replica.store.getExpireAt("ttl-key") > 0
                    && replica.store.lrange("list", 0, -1).equals(List.of("item"))
                    && "value".equals(replica.store.hget("hash", "field"))
                    && replica.store.sismember("set", "member") == 1
                    && replica.store.zscore("zset", "member") != null
                    && replica.aiCommandService.indexSize("vectors") == 1
                    && replica.store.xlen("stream") == 1, 5_000);
            assertEquals(master.store.getExpireAt("ttl-key"), replica.store.getExpireAt("ttl-key"));
        }
    }

    @Test
    void majorityElectionPromotesOneReplicaAndTheOtherFollows() throws Exception {
        int masterPort = freePort();
        int firstPort = freePort();
        int secondPort = freePort();
        long timeoutMs = 1_500;
        try (Node master = startNode("master", masterPort,
                    List.of(address(firstPort), address(secondPort)), timeoutMs);
             Node first = startNode("first", firstPort, List.of(address(masterPort), address(secondPort)), timeoutMs);
             Node second = startNode("second", secondPort, List.of(address(masterPort), address(firstPort)), timeoutMs)) {
            master.store.set("replication-check", "ready");
            first.replication.replicateOf("127.0.0.1", masterPort);
            second.replication.replicateOf("127.0.0.1", masterPort);
            await(() -> "ready".equals(first.store.get("replication-check"))
                    && "ready".equals(second.store.get("replication-check")), 7_000);
            await(() -> first.gossip.peers().containsKey(master.gossip.selfId())
                    && first.gossip.peers().containsKey(second.gossip.selfId())
                    && second.gossip.peers().containsKey(master.gossip.selfId())
                    && second.gossip.peers().containsKey(first.gossip.selfId()), 7_000);

            master.close();

            await(() -> first.replication.getRole() == ReplicationManager.Role.MASTER
                    || second.replication.getRole() == ReplicationManager.Role.MASTER, 10_000);
            Node promoted = first.replication.getRole() == ReplicationManager.Role.MASTER ? first : second;
            Node follower = promoted == first ? second : first;
            await(() -> follower.replication.getRole() == ReplicationManager.Role.REPLICA
                    && follower.replication.upstreamPort() == promoted.port, 7_000);

            try (RespClient client = new RespClient(promoted.port)) {
                assertEquals("+OK\r\n", client.command("SET", "after-election", "replicated"));
            }
            await(() -> "replicated".equals(follower.store.get("after-election")), 5_000);
        }
    }

    private Node startNode(String name, int port, List<String> seeds, long timeoutMs) throws Exception {
        ShardedStore store = new ShardedStore(2);
        AofLogger aof = new AofLogger(directory.resolve(name + "-" + port + ".aof"));
        RdbSnapshotter snapshot = new RdbSnapshotter(directory.resolve(name + "-" + port + ".rdb"));
        PubSubBroker pubSub = new PubSubBroker();
        AiCommandService aiCommandService = AiCommandService.create(store, null);
        EventExecutorGroup commandWorkers = new DefaultEventExecutorGroup(2);
        ReplicationManager replication = new ReplicationManager(
                store, snapshot, aof, aiCommandService, pubSub, commandWorkers, port);
        GossipClusterService gossip = seeds == null ? null
                : new GossipClusterService(port, timeoutMs, replication, seeds);
        EventLoopGroup boss = new NioEventLoopGroup(1);
        EventLoopGroup workers = new NioEventLoopGroup(1);
        Channel server = new ServerBootstrap()
                .group(boss, workers)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                                .addLast(new RespDecoder())
                                .addLast(new CommandHandler(store, aof, snapshot, pubSub,
                                        aiCommandService, replication, gossip, false, commandWorkers));
                    }
                })
                .bind(port).sync().channel();
        return new Node(port, store, aof, snapshot, aiCommandService, commandWorkers, replication, gossip,
                boss, workers, server);
    }

    private static String address(int port) {
        return "127.0.0.1:" + port;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void await(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(25);
        }
        assertTrue(condition.getAsBoolean(), "condition not met within " + timeoutMs + "ms");
    }

    private static final class Node implements Closeable {
        private final int port;
        private final ShardedStore store;
        private final AofLogger aof;
        private final RdbSnapshotter snapshot;
        private final AiCommandService aiCommandService;
        private final EventExecutorGroup commandWorkers;
        private final ReplicationManager replication;
        private final GossipClusterService gossip;
        private final EventLoopGroup boss;
        private final EventLoopGroup workers;
        private final Channel server;
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();

        private Node(int port, ShardedStore store, AofLogger aof, RdbSnapshotter snapshot,
                     AiCommandService aiCommandService,
                     EventExecutorGroup commandWorkers, ReplicationManager replication,
                     GossipClusterService gossip, EventLoopGroup boss, EventLoopGroup workers,
                     Channel server) {
            this.port = port;
            this.store = store;
            this.aof = aof;
            this.snapshot = snapshot;
            this.aiCommandService = aiCommandService;
            this.commandWorkers = commandWorkers;
            this.replication = replication;
            this.gossip = gossip;
            this.boss = boss;
            this.workers = workers;
            this.server = server;
        }

        @Override
        public void close() throws IOException {
            if (!closed.compareAndSet(false, true)) return;
            server.close().syncUninterruptibly();
            if (gossip != null) gossip.close();
            replication.close();
            commandWorkers.shutdownGracefully().syncUninterruptibly();
            workers.shutdownGracefully().syncUninterruptibly();
            boss.shutdownGracefully().syncUninterruptibly();
            aof.close();
            snapshot.close();
            aiCommandService.close();
            store.close();
        }
    }

    private static final class RespClient implements Closeable {
        private final Socket socket;
        private final InputStream input;
        private final OutputStream output;

        private RespClient(int port) throws IOException {
            socket = new Socket("127.0.0.1", port);
            socket.setSoTimeout(3_000);
            input = socket.getInputStream();
            output = socket.getOutputStream();
        }

        private String command(String... arguments) throws IOException {
            ByteArrayOutputStream request = new ByteArrayOutputStream();
            request.write(("*" + arguments.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            for (String argument : arguments) {
                byte[] bytes = argument.getBytes(StandardCharsets.UTF_8);
                request.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
                request.write(bytes);
                request.write("\r\n".getBytes(StandardCharsets.US_ASCII));
            }
            output.write(request.toByteArray());
            output.flush();
            return readResponse(input);
        }

        private static String readResponse(InputStream input) throws IOException {
            int prefix = input.read();
            if (prefix < 0) throw new IOException("server closed the connection");
            String header = readLine(input);
            if (prefix == '$') {
                int length = Integer.parseInt(header);
                if (length < 0) return "$" + header + "\r\n";
                byte[] body = input.readNBytes(length);
                if (body.length != length) throw new IOException("truncated bulk response");
                readLine(input);
                return "$" + header + "\r\n" + new String(body, StandardCharsets.UTF_8) + "\r\n";
            }
            return (char) prefix + header + "\r\n";
        }

        private static String readLine(InputStream input) throws IOException {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            int previous = -1;
            while (true) {
                int current = input.read();
                if (current < 0) throw new IOException("truncated RESP line");
                if (previous == '\r' && current == '\n') {
                    byte[] bytes = line.toByteArray();
                    return new String(bytes, 0, bytes.length - 1, StandardCharsets.US_ASCII);
                }
                line.write(current);
                previous = current;
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
