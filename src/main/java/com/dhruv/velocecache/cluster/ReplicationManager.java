package com.dhruv.velocecache.cluster;

import com.dhruv.velocecache.ai.AiCommandService;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.protocol.RespEncoder;
import com.dhruv.velocecache.server.CommandHandler;
import com.dhruv.velocecache.server.PubSubBroker;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.EventExecutorGroup;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class ReplicationManager implements AutoCloseable {
    public enum Role { MASTER, REPLICA }

    private enum HandshakeState { WAIT_PONG, WAIT_REPLCONF, WAIT_PSYNC, WAIT_FULL_SNAPSHOT, STREAMING }

    private final ShardedStore store;
    private final RdbSnapshotter snapshotter;
    private final AofLogger aofLogger;
    private final AiCommandService aiCommandService;
    private final PubSubBroker pubSubBroker;
    private final EventExecutorGroup commandWorkers;
    private final int localPort;
    private final ReplicationBacklog backlog = new ReplicationBacklog();
    private final EventLoopGroup clientGroup = new NioEventLoopGroup(1);
    private final AtomicLong connectionGeneration = new AtomicLong();
    private final Map<Channel, Integer> replicaPorts = new ConcurrentHashMap<>();

    private volatile Role role = Role.MASTER;
    private volatile Channel upstreamChannel;
    private volatile String upstreamHost;
    private volatile int upstreamPort = -1;
    private volatile String knownRunId = "?";
    private volatile long replicaOffset = -1;
    private volatile boolean closed;

    public ReplicationManager(ShardedStore store, RdbSnapshotter snapshotter, AofLogger aofLogger,
                              AiCommandService aiCommandService, PubSubBroker pubSubBroker,
                              EventExecutorGroup commandWorkers, int localPort) {
        this.store = java.util.Objects.requireNonNull(store);
        this.snapshotter = java.util.Objects.requireNonNull(snapshotter);
        this.aofLogger = aofLogger;
        this.aiCommandService = aiCommandService;
        this.pubSubBroker = java.util.Objects.requireNonNull(pubSubBroker);
        this.commandWorkers = java.util.Objects.requireNonNull(commandWorkers);
        this.localPort = localPort;
    }

    public Role getRole() {
        return role;
    }

    public long replicationOffset() {
        return replicaOffset;
    }

    public int localPort() {
        return localPort;
    }

    public String masterRunId() {
        return backlog.masterRunId();
    }

    public String upstreamRunId() {
        return knownRunId;
    }

    public long masterOffset() {
        return backlog.masterOffset();
    }

    public ReplicationBacklog backlog() {
        return backlog;
    }

    public void registerReplica(Channel channel, int listeningPort) {
        replicaPorts.put(channel, listeningPort);
    }

    public int replicaPort(Channel channel) {
        return replicaPorts.getOrDefault(channel, -1);
    }

    public void removeReplica(Channel channel) {
        replicaPorts.remove(channel);
        backlog.removeReplica(channel);
    }

    public String upstreamHost() {
        return upstreamHost;
    }

    public int upstreamPort() {
        return upstreamPort;
    }

    public String upstreamNodeAddress() {
        return upstreamHost == null ? null : upstreamHost + ":" + upstreamPort;
    }

    public boolean isReadOnly() {
        return role == Role.REPLICA;
    }

    public void replicateOf(String host, int port) {
        if (host == null || host.isBlank()) throw new IllegalArgumentException("master host cannot be empty");
        if (port < 1 || port > 65_535) throw new IllegalArgumentException("master port is out of range");
        boolean sameMaster = host.equalsIgnoreCase(upstreamHost) && port == upstreamPort;
        role = Role.REPLICA;
        upstreamHost = host;
        upstreamPort = port;
        if (!sameMaster) {
            knownRunId = "?";
            replicaOffset = -1;
        }
        long generation = connectionGeneration.incrementAndGet();
        Channel previous = upstreamChannel;
        upstreamChannel = null;
        if (previous != null) previous.close();
        connect(generation);
    }

    public void promoteToMaster() {
        role = Role.MASTER;
        upstreamHost = null;
        upstreamPort = -1;
        knownRunId = "?";
        replicaOffset = 0;
        connectionGeneration.incrementAndGet();
        Channel previous = upstreamChannel;
        upstreamChannel = null;
        if (previous != null) previous.close();
        backlog.newMasterRunId();
    }

    public void propagate(List<String> command, Channel origin) {
        if (role != Role.MASTER || (origin != null && backlog.isReplica(origin))) return;
        backlog.append(command);
    }

    public boolean handlePsync(ChannelHandlerContext context, String runId, long offset) {
        if (role != Role.MASTER) {
            context.writeAndFlush(RespEncoder.error(context.alloc(), "ERR cannot synchronize from a replica"));
            return true;
        }
        if (backlog.partialResync(context, runId, offset)) return true;
        try {
            byte[] snapshot = snapshotter.snapshotBytes(store);
            backlog.fullResync(context, snapshot);
            return true;
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to create replication snapshot", exception);
        }
    }

    public void replicationApplied() {
        replicaOffset++;
    }

    private void connect(long generation) {
        if (closed || role != Role.REPLICA || generation != connectionGeneration.get()) return;
        Bootstrap bootstrap = new Bootstrap()
                .group(clientGroup)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 1_500)
                .handler(new io.netty.channel.ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                                .addLast(new ReplicationProtocolDecoder())
                                .addLast(new UpstreamHandler(generation))
                                .addLast(new CommandHandler(store, aofLogger, snapshotter,
                                        pubSubBroker, aiCommandService, ReplicationManager.this,
                                        null, true, commandWorkers));
                    }
                });
        bootstrap.connect(upstreamHost, upstreamPort).addListener(result -> {
            if (!result.isSuccess()) {
                scheduleReconnect(generation);
                return;
            }
            Channel channel = ((io.netty.channel.ChannelFuture) result).channel();
            if (generation != connectionGeneration.get() || role != Role.REPLICA) {
                channel.close();
                return;
            }
            upstreamChannel = channel;
        });
    }

    private void scheduleReconnect(long generation) {
        if (closed || role != Role.REPLICA || generation != connectionGeneration.get()) return;
        clientGroup.schedule(() -> connect(generation), 500, TimeUnit.MILLISECONDS);
    }

    private final class UpstreamHandler extends ChannelInboundHandlerAdapter {
        private final long generation;
        private HandshakeState state = HandshakeState.WAIT_PONG;
        private String pendingRunId;
        private long pendingOffset;

        private UpstreamHandler(long generation) {
            this.generation = generation;
        }

        @Override
        public void channelActive(ChannelHandlerContext context) {
            writeCommand(context, "PING");
        }

        @Override
        public void channelRead(ChannelHandlerContext context, Object message) {
            if (message instanceof String response) {
                handleControlResponse(context, response);
            } else if (message instanceof ReplicationProtocolDecoder.SnapshotPayload payload) {
                handleSnapshot(context, payload.bytes());
            } else if (message instanceof List<?>) {
                if (state != HandshakeState.STREAMING) {
                    context.close();
                    return;
                }
                context.fireChannelRead(message);
            } else {
                context.fireChannelRead(message);
            }
        }

        private void handleControlResponse(ChannelHandlerContext context, String response) {
            if (response.startsWith("-")) {
                System.err.println("Replication upstream rejected request: " + response.substring(1));
                context.close();
                return;
            }
            if (state == HandshakeState.WAIT_PONG && response.equals("+PONG")) {
                state = HandshakeState.WAIT_REPLCONF;
                writeCommand(context, "REPLCONF", "listening-port", Integer.toString(localPort));
                return;
            }
            if (state == HandshakeState.WAIT_REPLCONF && response.equals("+OK")) {
                state = HandshakeState.WAIT_PSYNC;
                writeCommand(context, "PSYNC", knownRunId, Long.toString(replicaOffset));
                return;
            }
            if (state == HandshakeState.WAIT_PSYNC && response.startsWith("+CONTINUE ")) {
                knownRunId = response.substring("+CONTINUE ".length()).trim();
                state = HandshakeState.STREAMING;
                return;
            }
            if (state == HandshakeState.WAIT_PSYNC && response.startsWith("+FULLRESYNC ")) {
                String[] parts = response.substring("+FULLRESYNC ".length()).split("\\s+");
                if (parts.length != 2) {
                    context.close();
                    return;
                }
                try {
                    pendingRunId = parts[0];
                    pendingOffset = Long.parseLong(parts[1]);
                    state = HandshakeState.WAIT_FULL_SNAPSHOT;
                } catch (NumberFormatException exception) {
                    context.close();
                }
                return;
            }
            if (state == HandshakeState.STREAMING && response.equals("+OK")) return;
            context.close();
        }

        private void handleSnapshot(ChannelHandlerContext context, byte[] bytes) {
            if (state != HandshakeState.WAIT_FULL_SNAPSHOT) {
                context.close();
                return;
            }
            try {
                store.executeAtomically(() -> {
                    try {
                        snapshotter.loadBytes(bytes, store);
                    } catch (IOException exception) {
                        throw new java.util.concurrent.CompletionException(exception);
                    }
                    if (aofLogger != null) {
                        List<ShardedStore.EntrySnapshot> entries = store.snapshotEntries();
                        aofLogger.rewriteAsync(() -> CommandHandler.aofSnapshotCommands(entries));
                    }
                    return null;
                });
                knownRunId = pendingRunId;
                replicaOffset = pendingOffset;
                state = HandshakeState.STREAMING;
            } catch (RuntimeException exception) {
                System.err.println("Unable to load replication snapshot: " + exception.getMessage());
                context.close();
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            if (generation == connectionGeneration.get() && upstreamChannel == context.channel()) {
                upstreamChannel = null;
            }
            scheduleReconnect(generation);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            System.err.println("Replication connection failed: " + cause.getMessage());
            context.close();
        }
    }

    private static void writeCommand(ChannelHandlerContext context, String... command) {
        context.writeAndFlush(RespEncoder.array(context.alloc(), List.of(command)));
    }

    @Override
    public void close() {
        closed = true;
        connectionGeneration.incrementAndGet();
        Channel channel = upstreamChannel;
        upstreamChannel = null;
        if (channel != null) channel.close();
        clientGroup.shutdownGracefully().syncUninterruptibly();
    }
}
