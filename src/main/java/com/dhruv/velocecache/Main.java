package com.dhruv.velocecache;

import com.dhruv.velocecache.ai.AiCommandService;
import com.dhruv.velocecache.cluster.GossipClusterService;
import com.dhruv.velocecache.cluster.ReplicationManager;
import com.dhruv.velocecache.protocol.RespDecoder;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.server.CommandHandler;
import com.dhruv.velocecache.server.PubSubBroker;
import com.dhruv.velocecache.studio.HttpStudioServer;
import com.dhruv.velocecache.store.EvictionPolicy;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import picocli.CommandLine;
import picocli.CommandLine.Option;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

public class Main implements Callable<Integer> {

    @Option(names = {"-p", "--port"}, description = "Server port (default: 6379)")
    private int port = 6379;

    @Option(names = {"-s", "--shards"}, description = "Number of keyspace shards (default: CPU cores)")
    private int shards = Runtime.getRuntime().availableProcessors();

    @Option(names = "--maxmemory", description = "Maximum estimated keyspace memory in bytes (default: unlimited)")
    private long maxMemoryBytes;

    @Option(names = "--eviction", description = "Eviction policy: allkeys-lru, volatile-lru, allkeys-lfu, noeviction")
    private String eviction = "allkeys-lru";

    @Option(names = "--data-dir", description = "Directory for RDB and AOF data (default: ./data)")
    private Path dataDir = Path.of("./data");

    @Option(names = "--onnx-model-dir",
            description = "Optional directory containing all-MiniLM-L6-v2.onnx and vocab.txt")
    private Path onnxModelDirectory;

    @Option(names = "--seeds", split = ",",
            description = "Comma-separated cluster seed addresses (host:port)")
    private List<String> seeds = new ArrayList<>();

    @Option(names = "--cluster-node-timeout",
            description = "Cluster peer failure timeout in milliseconds (default: 4000)")
    private long clusterNodeTimeoutMs = 4_000;

    @Option(names = "--replicaof", arity = "2",
            description = "Start as a replica of the specified host and port")
    private String[] replicaOf;

    @Option(names = "--http-port", description = "Studio HTTP and WebSocket port (default: 8080)")
    private int httpPort = 8080;

    @Option(names = "--http-host", description = "Studio bind address (default: 127.0.0.1)")
    private String httpHost = "127.0.0.1";

    @Override
    public Integer call() throws Exception {
        boolean useEpoll = Epoll.isAvailable();
        EvictionPolicy evictionPolicy = EvictionPolicy.parse(eviction);
        int replicaPort = validateReplicaOf();
        if (httpPort < 0 || httpPort > 65_535) throw new IllegalArgumentException("HTTP port is out of range");
        Files.createDirectories(dataDir);
        ShardedStore store = new ShardedStore(shards, maxMemoryBytes, evictionPolicy);
        AofLogger aofLogger = new AofLogger(dataDir.resolve("appendonly.aof"));
        RdbSnapshotter snapshotter = new RdbSnapshotter(dataDir.resolve("dump.rdb"));
        PubSubBroker pubSubBroker = new PubSubBroker();

        EventLoopGroup boss = useEpoll ? new EpollEventLoopGroup(1) : new NioEventLoopGroup(1);
        EventLoopGroup workers = useEpoll ? new EpollEventLoopGroup() : new NioEventLoopGroup();
        EventExecutorGroup commandWorkers = new DefaultEventExecutorGroup(
                Math.max(2, Runtime.getRuntime().availableProcessors()));
        AiCommandService aiCommandService = null;
        ReplicationManager replicationManager = null;
        GossipClusterService gossipClusterService = null;
        HttpStudioServer httpStudioServer = null;

        try {
            aiCommandService = AiCommandService.create(store, onnxModelDirectory);
            AiCommandService commandService = aiCommandService;
            replicationManager = new ReplicationManager(store, snapshotter,
                    aofLogger, commandService, pubSubBroker, commandWorkers, port);
            recover(store, aofLogger, snapshotter);
            gossipClusterService = new GossipClusterService(
                    port, clusterNodeTimeoutMs, replicationManager, seeds);
            ReplicationManager replication = replicationManager;
            GossipClusterService gossip = gossipClusterService;
            store.setEvictionListener(key -> {
                List<String> deletion = List.of("DEL", key);
                aofLogger.appendFromShard(deletion);
                replication.propagate(deletion, null);
            });
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(boss, workers)
                    .channel(useEpoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 4096)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel channel) {
                            channel.pipeline()
                                    .addLast(new RespDecoder())
                                    .addLast(new CommandHandler(store, aofLogger, snapshotter,
                                            pubSubBroker, commandService, replication,
                                            gossip, false, commandWorkers));
                        }
                    });

            ChannelFuture future = bootstrap.bind(port).sync();
            if (replicaOf != null) {
                replication.replicateOf(replicaOf[0], replicaPort);
                gossip.addPeer(replicaOf[0], replicaPort);
            }
            httpStudioServer = new HttpStudioServer(httpHost, httpPort, store, replication,
                    gossip, commandService, aofLogger, snapshotter, pubSubBroker).start();
            System.out.printf("[INFO] VeloceCache started | RESP %d | Studio http://%s:%d | Transport: %s | Shards: %d%n",
                    port, httpHost, httpStudioServer.boundPort(),
                    useEpoll ? "Linux-epoll" : "Java-NIO", store.getShardCount());
            future.channel().closeFuture().sync();
        } finally {
            if (httpStudioServer != null) httpStudioServer.close();
            if (gossipClusterService != null) gossipClusterService.close();
            if (replicationManager != null) replicationManager.close();
            commandWorkers.shutdownGracefully().syncUninterruptibly();
            workers.shutdownGracefully().syncUninterruptibly();
            boss.shutdownGracefully().syncUninterruptibly();
            try {
                aofLogger.close();
            } finally {
                try {
                    snapshotter.close();
                } finally {
                    try {
                        if (aiCommandService != null) aiCommandService.close();
                    } finally {
                        store.close();
                    }
                }
            }
        }
        return 0;
    }

    private int validateReplicaOf() {
        if (replicaOf == null) return -1;
        if (replicaOf.length != 2 || replicaOf[0].isBlank()) {
            throw new IllegalArgumentException("--replicaof requires a host and port");
        }
        int upstreamPort = Integer.parseInt(replicaOf[1]);
        if (upstreamPort < 1 || upstreamPort > 65_535) {
            throw new IllegalArgumentException("--replicaof port is out of range");
        }
        return upstreamPort;
    }

    private static void recover(ShardedStore store, AofLogger aofLogger,
                                RdbSnapshotter snapshotter) throws IOException {
        Path aofPath = aofLogger.getPath();
        if (Files.exists(aofPath) && Files.size(aofPath) > 0) {
            EmbeddedChannel replayChannel = new EmbeddedChannel(new CommandHandler(store));
            try {
                aofLogger.replay(command -> {
                    replayChannel.writeInbound(command);
                    ByteBuf response = replayChannel.readOutbound();
                    if (response == null) throw new IllegalStateException("AOF command produced no response");
                    try {
                        if (response.isReadable() && response.getByte(response.readerIndex()) == '-') {
                            throw new IllegalStateException("AOF replay failed: "
                                    + response.toString(java.nio.charset.StandardCharsets.UTF_8));
                        }
                    } finally {
                        response.release();
                    }
                });
            } catch (IllegalStateException exception) {
                throw new IOException("Unable to replay append-only file", exception);
            } finally {
                replayChannel.finishAndReleaseAll();
            }
        } else {
            snapshotter.load(store);
        }
    }

    public static void main(String[] args) {
        int exitCode = new CommandLine(new Main()).execute(args);
        System.exit(exitCode);
    }
}
