package com.dhruv.velocecache.studio;

import com.dhruv.velocecache.ai.AiCommandService;
import com.dhruv.velocecache.cluster.GossipClusterService;
import com.dhruv.velocecache.cluster.ReplicationManager;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.server.PubSubBroker;
import com.dhruv.velocecache.store.ShardedStore;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StageSevenStudioTest {
    @TempDir
    Path directory;

    @Test
    void exposesMetricsStatusAndWebSocketCommandExecution() throws Exception {
        ShardedStore store = new ShardedStore(2);
        AofLogger aofLogger = new AofLogger(directory.resolve("appendonly.aof"));
        RdbSnapshotter snapshotter = new RdbSnapshotter(directory.resolve("dump.rdb"));
        PubSubBroker pubSubBroker = new PubSubBroker();
        AiCommandService aiCommandService = AiCommandService.create(store, null);
        EventExecutorGroup commandWorkers = new DefaultEventExecutorGroup(1);
        int redisPort = freePort();
        ReplicationManager replicationManager = new ReplicationManager(store, snapshotter,
                aofLogger, aiCommandService, pubSubBroker, commandWorkers, redisPort);
        GossipClusterService gossipClusterService = new GossipClusterService(
                redisPort, 4_000, replicationManager, java.util.List.of());
        HttpStudioServer studio = new HttpStudioServer("127.0.0.1", 0, store,
                replicationManager, gossipClusterService, aiCommandService, aofLogger,
                snapshotter, pubSubBroker).start();

        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
            URI base = URI.create("http://127.0.0.1:" + studio.boundPort());
            HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(base.resolve("/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, metrics.statusCode());
            assertTrue(metrics.headers().firstValue("Content-Type").orElse("")
                    .startsWith("text/plain; version=0.0.4"));
            assertTrue(metrics.body().contains("veloce_commands_total 0"));
            assertTrue(metrics.body().contains("veloce_replication_role 1"));

            HttpResponse<String> status = client.send(
                    HttpRequest.newBuilder(base.resolve("/api/status")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, status.statusCode());
            assertTrue(status.body().contains("\"role\":\"MASTER\""));
            assertTrue(status.body().contains("\"selfId\":\"" + gossipClusterService.selfId() + "\""));
            assertTrue(status.body().contains("\"redisPort\":" + redisPort));

            CompletableFuture<String> response = new CompletableFuture<>();
            AtomicReference<WebSocket> socketRef = new AtomicReference<>();
            WebSocket.Listener listener = new WebSocket.Listener() {
                private final StringBuilder content = new StringBuilder();

                @Override
                public void onOpen(WebSocket webSocket) {
                    socketRef.set(webSocket);
                    webSocket.request(1);
                    webSocket.sendText("SET studio:key \"hello world\"", true);
                }

                @Override
                public CompletableFuture<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                    content.append(data);
                    if (last) response.complete(content.toString());
                    webSocket.request(1);
                    return null;
                }

                @Override
                public void onError(WebSocket webSocket, Throwable error) {
                    response.completeExceptionally(error);
                }
            };
            WebSocket socket = client.newWebSocketBuilder()
                    .connectTimeout(Duration.ofSeconds(3))
                    .buildAsync(URI.create("ws://127.0.0.1:" + studio.boundPort() + "/ws/cli"), listener)
                    .get(5, TimeUnit.SECONDS);
            assertEquals("+OK\r\n", response.get(5, TimeUnit.SECONDS));
            assertEquals("hello world", store.get("studio:key"));
            socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(3, TimeUnit.SECONDS);

            HttpResponse<String> updatedMetrics = client.send(
                    HttpRequest.newBuilder(base.resolve("/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertTrue(updatedMetrics.body().contains("veloce_commands_total 1"));
            assertTrue(updatedMetrics.body().contains("veloce_keys_total 1"));
            assertTrue(socketRef.get() == socket);
        } finally {
            studio.close();
            gossipClusterService.close();
            replicationManager.close();
            commandWorkers.shutdownGracefully().syncUninterruptibly();
            aiCommandService.close();
            snapshotter.close();
            aofLogger.close();
            store.close();
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
