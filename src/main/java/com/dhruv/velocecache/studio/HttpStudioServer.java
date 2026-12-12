package com.dhruv.velocecache.studio;

import com.dhruv.velocecache.ai.AiCommandService;
import com.dhruv.velocecache.cluster.GossipClusterService;
import com.dhruv.velocecache.cluster.ReplicationManager;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.server.CommandHandler;
import com.dhruv.velocecache.server.PubSubBroker;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.util.CharsetUtil;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

public final class HttpStudioServer implements AutoCloseable {
    private static final String METRICS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";
    private static final int MAX_HTTP_CONTENT_LENGTH = 1_048_576;
    private static final String DASHBOARD_NOT_BUILT = """
            <!doctype html>
            <html lang="en"><meta charset="utf-8"><title>VeloceCache Studio</title>
            <body><h1>VeloceCache Studio</h1>
            <p>The React dashboard is not bundled in this build. Run
            <code>npm --prefix studio run dev</code> for local development.</p>
            </body></html>
            """;

    private final String host;
    private final int port;
    private final ShardedStore store;
    private final ReplicationManager replicationManager;
    private final GossipClusterService gossipClusterService;
    private final AiCommandService aiCommandService;
    private final AofLogger aofLogger;
    private final RdbSnapshotter snapshotter;
    private final PubSubBroker pubSubBroker;
    private final EventLoopGroup bossGroup = new NioEventLoopGroup(1);
    private final EventLoopGroup workerGroup = new NioEventLoopGroup();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile Channel serverChannel;

    public HttpStudioServer(String host, int port, ShardedStore store,
                            ReplicationManager replicationManager,
                            GossipClusterService gossipClusterService,
                            AiCommandService aiCommandService, AofLogger aofLogger,
                            RdbSnapshotter snapshotter, PubSubBroker pubSubBroker) {
        if (host == null || host.isBlank()) throw new IllegalArgumentException("HTTP bind host cannot be empty");
        if (port < 0 || port > 65_535) throw new IllegalArgumentException("HTTP port is out of range");
        this.host = host;
        this.port = port;
        this.store = java.util.Objects.requireNonNull(store);
        this.replicationManager = java.util.Objects.requireNonNull(replicationManager);
        this.gossipClusterService = gossipClusterService;
        this.aiCommandService = java.util.Objects.requireNonNull(aiCommandService);
        this.aofLogger = aofLogger;
        this.snapshotter = snapshotter;
        this.pubSubBroker = java.util.Objects.requireNonNull(pubSubBroker);
    }

    public synchronized HttpStudioServer start() throws InterruptedException {
        if (serverChannel != null) throw new IllegalStateException("HTTP Studio server is already started");
        if (closed.get()) throw new IllegalStateException("HTTP Studio server is closed");
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                                .addLast(new HttpServerCodec())
                                .addLast(new io.netty.handler.codec.http.HttpObjectAggregator(MAX_HTTP_CONTENT_LENGTH))
                                .addLast(new WebSocketOriginGuard())
                                .addLast(new WebSocketServerProtocolHandler("/ws/cli", null, true, 65_536))
                                .addLast(new StudioHttpHandler())
                                .addLast(new WebSocketCliHandler());
                    }
                });
        ChannelFuture bind = bootstrap.bind(host, port).sync();
        serverChannel = bind.channel();
        return this;
    }

    public int boundPort() {
        Channel channel = serverChannel;
        if (channel == null || !channel.isActive()) throw new IllegalStateException("HTTP Studio server is not running");
        return ((java.net.InetSocketAddress) channel.localAddress()).getPort();
    }

    private String metrics() {
        long commandCount = store.getCommandsProcessed();
        long keys = store.getKeyCount();
        long usedMemory = store.getUsedMemoryBytes();
        long evictedKeys = store.getEvictedKeysTotal();
        int isMaster = replicationManager.getRole() == ReplicationManager.Role.MASTER ? 1 : 0;
        long offset = isMaster == 1 ? replicationManager.masterOffset() : replicationManager.replicationOffset();
        int indexes = aiCommandService.indexCount();
        return "# HELP veloce_commands_total Commands handled by VeloceCache.\n"
                + "# TYPE veloce_commands_total counter\n"
                + "veloce_commands_total " + commandCount + "\n"
                + "# HELP veloce_keys_total Number of live keys.\n"
                + "# TYPE veloce_keys_total gauge\n"
                + "veloce_keys_total " + keys + "\n"
                + "# HELP veloce_used_memory_bytes Estimated keyspace memory usage.\n"
                + "# TYPE veloce_used_memory_bytes gauge\n"
                + "veloce_used_memory_bytes " + usedMemory + "\n"
                + "# HELP veloce_evicted_keys_total Keys removed by maxmemory eviction.\n"
                + "# TYPE veloce_evicted_keys_total counter\n"
                + "veloce_evicted_keys_total " + evictedKeys + "\n"
                + "# HELP veloce_replication_role Whether this node is a master (1) or replica (0).\n"
                + "# TYPE veloce_replication_role gauge\n"
                + "veloce_replication_role " + isMaster + "\n"
                + "# HELP veloce_replication_offset Current replication offset.\n"
                + "# TYPE veloce_replication_offset gauge\n"
                + "veloce_replication_offset " + offset + "\n"
                + "# HELP veloce_vector_indexes_total Number of vector indexes.\n"
                + "# TYPE veloce_vector_indexes_total gauge\n"
                + "veloce_vector_indexes_total " + indexes + "\n";
    }

    private String statusJson() {
        boolean master = replicationManager.getRole() == ReplicationManager.Role.MASTER;
        long offset = master ? replicationManager.masterOffset() : replicationManager.replicationOffset();
        String runId = master ? replicationManager.masterRunId() : replicationManager.upstreamRunId();
        List<GossipClusterService.PeerNode> peers = gossipClusterService == null ? List.of()
                : gossipClusterService.peers().values().stream()
                .sorted(Comparator.comparing(GossipClusterService.PeerNode::nodeId)).toList();
        StringBuilder json = new StringBuilder(512)
                .append("{\"role\":\"").append(master ? "MASTER" : "REPLICA").append('"')
                .append(",\"selfId\":\"").append(jsonEscape(gossipClusterService == null ? "" : gossipClusterService.selfId())).append('"')
                .append(",\"masterRunId\":\"").append(jsonEscape(runId)).append('"')
                .append(",\"masterOffset\":").append(offset)
                .append(",\"replicationOffset\":").append(replicationManager.replicationOffset())
                .append(",\"redisPort\":").append(replicationManager.localPort())
                .append(",\"shardCount\":").append(store.getShardCount())
                .append(",\"keys\":").append(store.getKeyCount())
                .append(",\"usedMemoryBytes\":").append(store.getUsedMemoryBytes())
                .append(",\"maxMemoryBytes\":").append(store.getMaxMemoryBytes())
                .append(",\"evictedKeysTotal\":").append(store.getEvictedKeysTotal())
                .append(",\"commandsTotal\":").append(store.getCommandsProcessed())
                .append(",\"vectorIndexesTotal\":").append(aiCommandService.indexCount())
                .append(",\"peers\":[");
        for (int i = 0; i < peers.size(); i++) {
            GossipClusterService.PeerNode peer = peers.get(i);
            if (i > 0) json.append(',');
            json.append("{\"nodeId\":\"").append(jsonEscape(peer.nodeId()))
                    .append("\",\"host\":\"").append(jsonEscape(peer.host()))
                    .append("\",\"port\":").append(peer.port())
                    .append(",\"role\":\"").append(peer.role().name())
                    .append("\",\"masterNodeId\":\"").append(jsonEscape(peer.masterNodeId()))
                    .append("\",\"replicationOffset\":").append(peer.replicationOffset())
                    .append(",\"epoch\":").append(peer.epoch())
                    .append(",\"lastSeenMs\":").append(peer.lastSeenMs())
                    .append(",\"healthState\":\"").append(peer.healthState().name()).append("\"}");
        }
        return json.append("]}").toString();
    }

    private static String jsonEscape(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char character = value.charAt(i);
            switch (character) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (character < 0x20) escaped.append(String.format(Locale.ROOT, "\\u%04x", (int) character));
                    else escaped.append(character);
                }
            }
        }
        return escaped.toString();
    }

    private final class StudioHttpHandler extends SimpleChannelInboundHandler<FullHttpRequest> {
        @Override
        protected void channelRead0(ChannelHandlerContext context, FullHttpRequest request) {
            if (!request.decoderResult().isSuccess()) {
                respond(context, request, HttpResponseStatus.BAD_REQUEST, "text/plain; charset=utf-8", "Malformed HTTP request");
                return;
            }
            String path = new QueryStringDecoder(request.uri()).path();
            if (request.method().equals(HttpMethod.OPTIONS)) {
                respond(context, request, HttpResponseStatus.NO_CONTENT, "text/plain; charset=utf-8", "");
            } else if (request.method().equals(HttpMethod.GET) && path.equals("/metrics")) {
                respond(context, request, HttpResponseStatus.OK, METRICS_CONTENT_TYPE, metrics());
            } else if (request.method().equals(HttpMethod.GET) && path.equals("/api/status")) {
                respond(context, request, HttpResponseStatus.OK, "application/json; charset=utf-8", statusJson());
            } else if (request.method().equals(HttpMethod.GET) && (path.equals("/") || path.startsWith("/assets/"))) {
                serveStatic(context, request, path);
            } else {
                respond(context, request, HttpResponseStatus.NOT_FOUND, "application/json; charset=utf-8",
                        "{\"error\":\"not found\"}");
            }
        }

        private void serveStatic(ChannelHandlerContext context, FullHttpRequest request, String path) {
            String normalized = path.replace('\\', '/');
            if (normalized.contains("..")) {
                respond(context, request, HttpResponseStatus.BAD_REQUEST, "text/plain; charset=utf-8", "Invalid asset path");
                return;
            }
            String resource = path.equals("/") ? "static/studio/index.html"
                    : "static/studio" + path;
            try (InputStream input = getClass().getClassLoader().getResourceAsStream(resource)) {
                if (input == null) {
                    if (path.equals("/")) {
                        respond(context, request, HttpResponseStatus.OK, "text/html; charset=utf-8", DASHBOARD_NOT_BUILT);
                    } else {
                        respond(context, request, HttpResponseStatus.NOT_FOUND, "text/plain; charset=utf-8", "Not found");
                    }
                    return;
                }
                byte[] contents = input.readAllBytes();
                respondBytes(context, request, HttpResponseStatus.OK, contentType(path), contents);
            } catch (IOException exception) {
                System.err.println("Unable to read Studio asset: " + exception.getMessage());
                respond(context, request, HttpResponseStatus.INTERNAL_SERVER_ERROR,
                        "text/plain; charset=utf-8", "Unable to load Studio asset");
            }
        }

        private void respond(ChannelHandlerContext context, FullHttpRequest request, HttpResponseStatus status,
                             String contentType, String body) {
            respondBytes(context, request, status, contentType, body.getBytes(StandardCharsets.UTF_8));
        }

        private void respondBytes(ChannelHandlerContext context, FullHttpRequest request,
                                  HttpResponseStatus status, String contentType, byte[] body) {
            FullHttpResponse response = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, status, context.alloc().buffer(body.length).writeBytes(body));
            response.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType);
            response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
            response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_METHODS, "GET, OPTIONS");
            response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type");
            HttpUtil.setContentLength(response, body.length);
            boolean keepAlive = HttpUtil.isKeepAlive(request);
            if (keepAlive) HttpUtil.setKeepAlive(response, true);
            context.writeAndFlush(response);
            if (!keepAlive) context.close();
        }
    }

    private static final class WebSocketOriginGuard extends SimpleChannelInboundHandler<FullHttpRequest> {
        @Override
        protected void channelRead0(ChannelHandlerContext context, FullHttpRequest request) {
            String path = new QueryStringDecoder(request.uri()).path();
            String origin = request.headers().get(HttpHeaderNames.ORIGIN);
            if (!path.equals("/ws/cli") || origin == null || isLoopbackOrigin(origin)) {
                context.fireChannelRead(request.retain());
                return;
            }
            FullHttpResponse response = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.FORBIDDEN);
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
            context.writeAndFlush(response).addListener(io.netty.channel.ChannelFutureListener.CLOSE);
        }

        private static boolean isLoopbackOrigin(String origin) {
            try {
                String host = java.net.URI.create(origin).getHost();
                if (host == null) return false;
                host = host.toLowerCase(Locale.ROOT);
                return host.equals("localhost") || host.equals("127.0.0.1") || host.equals("::1");
            } catch (IllegalArgumentException exception) {
                return false;
            }
        }
    }

    private final class WebSocketCliHandler extends SimpleChannelInboundHandler<TextWebSocketFrame> {
        private EmbeddedChannel commandChannel;

        @Override
        public void handlerAdded(ChannelHandlerContext context) {
            commandChannel = new EmbeddedChannel(new CommandHandler(store, aofLogger, snapshotter,
                    pubSubBroker, aiCommandService, replicationManager, gossipClusterService,
                    false, Runnable::run));
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, TextWebSocketFrame frame) {
            try {
                List<String> command = parseCommandLine(frame.text());
                if (command.isEmpty()) {
                    sendFrame(context, "-ERR empty command\r\n");
                    return;
                }
                commandChannel.writeInbound(command);
                commandChannel.runPendingTasks();
                StringBuilder response = new StringBuilder();
                Object outbound;
                while ((outbound = commandChannel.readOutbound()) != null) {
                    if (outbound instanceof ByteBuf bytes) {
                        try {
                            response.append(bytes.toString(CharsetUtil.UTF_8));
                        } finally {
                            bytes.release();
                        }
                    }
                }
                if (response.isEmpty()) response.append("-ERR command produced no response\r\n");
                sendFrame(context, response.toString());
            } catch (IllegalArgumentException exception) {
                sendFrame(context, "-ERR " + exception.getMessage() + "\r\n");
            }
        }

        private void sendFrame(ChannelHandlerContext context, String response) {
            if (context.channel().isActive()) context.writeAndFlush(new TextWebSocketFrame(response));
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) throws Exception {
            if (commandChannel != null) commandChannel.finishAndReleaseAll();
            super.channelInactive(context);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            System.err.println("Studio WebSocket failed: " + cause.getMessage());
            context.close();
        }
    }

    private static List<String> parseCommandLine(String line) {
        List<String> arguments = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char quote = 0;
        boolean escaped = false;
        boolean started = false;
        for (int i = 0; i < line.length(); i++) {
            char character = line.charAt(i);
            if (escaped) {
                current.append(character);
                escaped = false;
                started = true;
            } else if (character == '\\') {
                escaped = true;
                started = true;
            } else if (quote != 0) {
                if (character == quote) quote = 0;
                else current.append(character);
                started = true;
            } else if (character == '"' || character == '\'') {
                quote = character;
                started = true;
            } else if (Character.isWhitespace(character)) {
                if (started) {
                    arguments.add(current.toString());
                    current.setLength(0);
                    started = false;
                }
            } else {
                current.append(character);
                started = true;
            }
        }
        if (escaped) throw new IllegalArgumentException("command ends with an escape character");
        if (quote != 0) throw new IllegalArgumentException("unclosed quote in command");
        if (started) arguments.add(current.toString());
        if (arguments.size() > 128) throw new IllegalArgumentException("command has too many arguments");
        return List.copyOf(arguments);
    }

    private static String contentType(String path) {
        if (path.endsWith(".js")) return "application/javascript; charset=utf-8";
        if (path.endsWith(".css")) return "text/css; charset=utf-8";
        if (path.endsWith(".svg")) return "image/svg+xml";
        if (path.endsWith(".png")) return "image/png";
        if (path.endsWith(".woff2")) return "font/woff2";
        return "text/html; charset=utf-8";
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) return;
        Channel channel = serverChannel;
        serverChannel = null;
        if (channel != null) channel.close().syncUninterruptibly();
        workerGroup.shutdownGracefully().syncUninterruptibly();
        bossGroup.shutdownGracefully().syncUninterruptibly();
    }
}
