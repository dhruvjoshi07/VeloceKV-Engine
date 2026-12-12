package com.dhruv.velocecache.server;

import com.dhruv.velocecache.ai.AiCommandService;
import com.dhruv.velocecache.ai.HnswIndex;
import com.dhruv.velocecache.cluster.GossipClusterService;
import com.dhruv.velocecache.cluster.ReplicationManager;
import com.dhruv.velocecache.protocol.RespEncoder;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.store.OutOfMemoryCommandException;
import com.dhruv.velocecache.store.EventStream;
import com.dhruv.velocecache.store.ShardedStore;
import com.dhruv.velocecache.store.StreamId;
import com.dhruv.velocecache.store.WrongTypeException;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

public class CommandHandler extends SimpleChannelInboundHandler<List<String>> {
    private static final Object AOF_COMMAND_LOCK = new Object();
    private static final ReentrantLock[] AOF_KEY_LOCKS = createAofKeyLocks();

    private final ShardedStore store;
    private final AofLogger aofLogger;
    private final RdbSnapshotter snapshotter;
    private final PubSubBroker pubSubBroker;
    private final AiCommandService aiCommandService;
    private final ReplicationManager replicationManager;
    private final GossipClusterService gossipClusterService;
    private final Executor commandExecutor;
    private final boolean replicationStream;
    private final ClientSession session = new ClientSession();
    private final Deque<List<String>> requestQueue = new ArrayDeque<>();
    private boolean commandInFlight;

    public CommandHandler(ShardedStore store) {
        this(store, null, null, new PubSubBroker(), null, null, null, false, Runnable::run);
    }

    public CommandHandler(ShardedStore store, AofLogger aofLogger, RdbSnapshotter snapshotter) {
        this(store, aofLogger, snapshotter, new PubSubBroker(), null, null, null, false, Runnable::run);
    }

    public CommandHandler(ShardedStore store, AofLogger aofLogger, RdbSnapshotter snapshotter,
                          PubSubBroker pubSubBroker) {
        this(store, aofLogger, snapshotter, pubSubBroker, null, null, null, false, Runnable::run);
    }

    public CommandHandler(ShardedStore store, AofLogger aofLogger, RdbSnapshotter snapshotter,
                          PubSubBroker pubSubBroker, Executor commandExecutor) {
        this(store, aofLogger, snapshotter, pubSubBroker, null, null, null, false, commandExecutor);
    }

    public CommandHandler(ShardedStore store, AofLogger aofLogger, RdbSnapshotter snapshotter,
                          PubSubBroker pubSubBroker, AiCommandService aiCommandService,
                          Executor commandExecutor) {
        this(store, aofLogger, snapshotter, pubSubBroker, aiCommandService,
                null, null, false, commandExecutor);
    }

    public CommandHandler(ShardedStore store, AofLogger aofLogger, RdbSnapshotter snapshotter,
                          PubSubBroker pubSubBroker, AiCommandService aiCommandService,
                          ReplicationManager replicationManager, GossipClusterService gossipClusterService,
                          boolean replicationStream, Executor commandExecutor) {
        this.store = store;
        this.aofLogger = aofLogger;
        this.snapshotter = snapshotter;
        this.pubSubBroker = java.util.Objects.requireNonNull(pubSubBroker);
        this.aiCommandService = aiCommandService;
        this.replicationManager = replicationManager;
        this.gossipClusterService = gossipClusterService;
        this.replicationStream = replicationStream;
        this.commandExecutor = java.util.Objects.requireNonNull(commandExecutor);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, List<String> cmd) {
        store.recordCommandProcessed();
        requestQueue.addLast(List.copyOf(cmd));
        processNext(ctx);
    }

    private void processNext(ChannelHandlerContext ctx) {
        if (commandInFlight || requestQueue.isEmpty()) return;
        commandInFlight = true;
        try {
            processCommand(ctx, requestQueue.removeFirst());
        } catch (Throwable failure) {
            completeFailure(ctx, failure);
        }
    }

    private void processCommand(ChannelHandlerContext ctx, List<String> cmd) {
        if (cmd.isEmpty()) {
            completeCurrentCommand(ctx);
            return;
        }
        String op = cmd.get(0).toUpperCase(Locale.ROOT);
        if (!replicationStream && replicationManager != null && replicationManager.isReadOnly()
                && isMutation(op)) {
            ctx.write(RespEncoder.error(ctx.alloc(), "READONLY You can't write against a read only replica"));
            completeCurrentCommand(ctx);
            return;
        }
        if (session.inPubSubMode() && !isAllowedInPubSubMode(op)) {
            ctx.write(RespEncoder.error(ctx.alloc(), "ERR Can't execute '" + op + "': only (P|S)SUBSCRIBE, "
                    + "UNSUBSCRIBE, PING, QUIT allowed in this context"));
            completeCurrentCommand(ctx);
            return;
        }
        if (op.equals("MULTI")) {
            if (cmd.size() != 1) ctx.write(RespEncoder.error(ctx.alloc(), "ERR wrong number of arguments for 'multi'"));
            else if (session.inTransaction()) ctx.write(RespEncoder.error(ctx.alloc(), "ERR MULTI calls can not be nested"));
            else {
                session.startTransaction();
                ctx.write(RespEncoder.simpleString(ctx.alloc(), "OK"));
            }
            completeCurrentCommand(ctx);
            return;
        }
        if (op.equals("DISCARD")) {
            if (cmd.size() != 1) ctx.write(RespEncoder.error(ctx.alloc(), "ERR wrong number of arguments for 'discard'"));
            else if (!session.inTransaction()) ctx.write(RespEncoder.error(ctx.alloc(), "ERR DISCARD without MULTI"));
            else {
                session.clearTransaction();
                ctx.write(RespEncoder.simpleString(ctx.alloc(), "OK"));
            }
            completeCurrentCommand(ctx);
            return;
        }
        if (op.equals("WATCH")) {
            handleWatch(ctx, cmd);
            return;
        }
        if (session.inTransaction() && !op.equals("EXEC")) {
            if (op.equals("MULTI") || op.equals("DISCARD")) {
                ctx.write(RespEncoder.error(ctx.alloc(), "ERR command not allowed inside MULTI"));
            } else {
                session.queue(cmd);
                ctx.write(RespEncoder.simpleString(ctx.alloc(), "QUEUED"));
            }
            completeCurrentCommand(ctx);
            return;
        }
        if (op.equals("EXEC")) {
            handleExec(ctx, cmd);
            return;
        }
        if (op.equals("SUBSCRIBE")) {
            handleSubscribe(ctx, cmd);
            completeCurrentCommand(ctx);
            return;
        }
        if (op.equals("UNSUBSCRIBE")) {
            handleUnsubscribe(ctx, cmd);
            completeCurrentCommand(ctx);
            return;
        }
        if (op.equals("QUIT")) {
            ctx.writeAndFlush(RespEncoder.simpleString(ctx.alloc(), "OK")).addListener(ChannelFutureListener.CLOSE);
            return;
        }

        if (op.equals("PING")) {
            ctx.write(executeCommand(ctx, cmd));
            completeCurrentCommand(ctx);
            return;
        }

        if (aofLogger != null && isMutation(op)) {
            dispatchCommand(ctx, () -> withAofKeyLocks(cmd, () -> executeWithCommandGate(ctx, cmd, op)));
        } else if (aofLogger != null && needsAofOrdering(op)) {
            dispatchCommand(ctx, () -> {
                synchronized (AOF_COMMAND_LOCK) {
                    return executeWithCommandGate(ctx, cmd, op);
                }
            });
        } else {
            dispatchCommand(ctx, () -> executeWithCommandGate(ctx, cmd, op));
        }
    }

    private static ReentrantLock[] createAofKeyLocks() {
        ReentrantLock[] locks = new ReentrantLock[256];
        for (int i = 0; i < locks.length; i++) locks[i] = new ReentrantLock(true);
        return locks;
    }

    private static <T> T withAofKeyLocks(List<String> cmd, Supplier<T> action) {
        String op = cmd.getFirst().toUpperCase(Locale.ROOT);
        boolean[] selected = new boolean[AOF_KEY_LOCKS.length];
        if (op.equals("FLUSHALL")) {
            Arrays.fill(selected, true);
        } else if (op.equals("MSET")) {
            for (int i = 1; i < cmd.size(); i += 2) selectAofKeyLock(selected, cmd.get(i));
        } else {
            int firstKey = 1;
            if (firstKey < cmd.size()) {
                if (op.equals("DEL")) {
                    for (int i = firstKey; i < cmd.size(); i++) selectAofKeyLock(selected, cmd.get(i));
                } else {
                    selectAofKeyLock(selected, cmd.get(firstKey));
                }
            }
        }

        int[] indexes = new int[selected.length];
        int count = 0;
        for (int i = 0; i < selected.length; i++) if (selected[i]) indexes[count++] = i;
        for (int i = 0; i < count; i++) AOF_KEY_LOCKS[indexes[i]].lock();
        try {
            return action.get();
        } finally {
            for (int i = count - 1; i >= 0; i--) AOF_KEY_LOCKS[indexes[i]].unlock();
        }
    }

    private static void selectAofKeyLock(boolean[] selected, String key) {
        selected[Math.floorMod(key.hashCode(), selected.length)] = true;
    }

    private ByteBuf executeWithCommandGate(ChannelHandlerContext ctx, List<String> cmd, String op) {
        return op.equals("SAVE") || op.equals("BGREWRITEAOF") || op.equals("PSYNC")
                ? store.executeAtomically(() -> executeCommand(ctx, cmd))
                : store.withCommandLock(() -> executeCommand(ctx, cmd));
    }

    private void dispatchCommand(ChannelHandlerContext ctx, Supplier<ByteBuf> command) {
        try {
            commandExecutor.execute(() -> {
                try {
                    completeWithResponse(ctx, command.get());
                } catch (Throwable failure) {
                    completeFailure(ctx, failure);
                }
            });
        } catch (RuntimeException failure) {
            completeFailure(ctx, failure);
        }
    }

    private void completeWithResponse(ChannelHandlerContext ctx, ByteBuf response) {
        if (replicationStream) {
            boolean applied = response.isReadable() && response.getByte(response.readerIndex()) != '-';
            response.release();
            runOnChannel(ctx, () -> {
                if (applied && replicationManager != null) replicationManager.replicationApplied();
                else ctx.close();
                completeCurrentCommand(ctx);
            });
            return;
        }
        runOnChannel(ctx, () -> {
            if (ctx.channel().isActive()) ctx.writeAndFlush(response);
            else response.release();
            completeCurrentCommand(ctx);
        });
    }

    private void completeFailure(ChannelHandlerContext ctx, Throwable failure) {
        if (replicationStream) {
            System.err.println("Replication command failed: " + failure.getMessage());
            runOnChannel(ctx, () -> {
                requestQueue.clear();
                commandInFlight = false;
                ctx.close();
            });
            return;
        }
        runOnChannel(ctx, () -> {
            String message = failure.getMessage();
            if (message == null || message.isBlank()) message = failure.getClass().getSimpleName();
            message = message.replace('\r', ' ').replace('\n', ' ');
            System.err.println("Command execution failed: " + message);
            if (ctx.channel().isActive()) {
                ctx.writeAndFlush(RespEncoder.error(ctx.alloc(), "ERR " + message));
            }
            completeCurrentCommand(ctx);
        });
    }

    private void completeCurrentCommand(ChannelHandlerContext ctx) {
        commandInFlight = false;
        processNext(ctx);
    }

    private static void runOnChannel(ChannelHandlerContext ctx, Runnable task) {
        if (ctx.executor().inEventLoop()) task.run();
        else ctx.executor().execute(task);
    }

    private void handleWatch(ChannelHandlerContext ctx, List<String> cmd) {
        if (session.inTransaction()) {
            ctx.write(RespEncoder.error(ctx.alloc(), "ERR WATCH inside MULTI is not allowed"));
            completeCurrentCommand(ctx);
            return;
        }
        if (cmd.size() < 2) {
            ctx.write(RespEncoder.error(ctx.alloc(), "ERR wrong number of arguments for 'watch'"));
            completeCurrentCommand(ctx);
            return;
        }
        dispatchCommand(ctx, () -> {
            store.executeAtomically(() -> {
                for (String key : cmd.subList(1, cmd.size())) session.watch(key, store.keyVersion(key));
                return null;
            });
            return RespEncoder.simpleString(ctx.alloc(), "OK");
        });
    }

    private void handleExec(ChannelHandlerContext ctx, List<String> cmd) {
        if (cmd.size() != 1) {
            ctx.write(RespEncoder.error(ctx.alloc(), "ERR wrong number of arguments for 'exec'"));
            completeCurrentCommand(ctx);
            return;
        }
        if (!session.inTransaction()) {
            ctx.write(RespEncoder.error(ctx.alloc(), "ERR EXEC without MULTI"));
            completeCurrentCommand(ctx);
            return;
        }

        List<List<String>> queuedCommands = session.queuedCommands();
        Map<String, Long> watchedVersions = session.watchedVersions();
        session.clearTransaction();
        dispatchCommand(ctx, () -> {
            Supplier<ByteBuf> execution = () -> {
                for (Map.Entry<String, Long> watched : watchedVersions.entrySet()) {
                    if (store.keyVersion(watched.getKey()) != watched.getValue()) return nilArray(ctx);
                }
                List<ByteBuf> responses = new ArrayList<>();
                for (List<String> queued : queuedCommands) responses.add(executeCommand(ctx, queued));
                return encodeRawArray(ctx, responses);
            };
            if (aofLogger == null) return store.executeAtomically(execution);
            synchronized (AOF_COMMAND_LOCK) {
                return store.executeAtomically(execution);
            }
        });
    }

    private static ByteBuf nilArray(ChannelHandlerContext ctx) {
        ByteBuf response = ctx.alloc().buffer(5);
        response.writeCharSequence("*-1\r\n", StandardCharsets.US_ASCII);
        return response;
    }

    private static ByteBuf encodeRawArray(ChannelHandlerContext ctx, List<ByteBuf> values) {
        int capacity = 32;
        for (ByteBuf value : values) capacity = Math.addExact(capacity, value.readableBytes());
        ByteBuf response = ctx.alloc().buffer(capacity);
        response.writeCharSequence("*" + values.size() + "\r\n", StandardCharsets.US_ASCII);
        try {
            for (ByteBuf value : values) response.writeBytes(value, value.readerIndex(), value.readableBytes());
        } finally {
            for (ByteBuf value : values) value.release();
        }
        return response;
    }

    private void handleSubscribe(ChannelHandlerContext ctx, List<String> cmd) {
        if (cmd.size() < 2) {
            ctx.write(RespEncoder.error(ctx.alloc(), "ERR wrong number of arguments for 'subscribe'"));
            return;
        }
        for (String topic : cmd.subList(1, cmd.size())) {
            pubSubBroker.subscribe(ctx.channel(), topic);
            session.addSubscription(topic);
            ctx.write(subscriptionResponse(ctx, "subscribe", topic, session.subscriptionCount()));
        }
    }

    private void handleUnsubscribe(ChannelHandlerContext ctx, List<String> cmd) {
        List<String> topics = cmd.size() == 1
                ? new ArrayList<>(session.subscriptions())
                : cmd.subList(1, cmd.size());
        if (topics.isEmpty()) {
            ctx.write(subscriptionResponse(ctx, "unsubscribe", null, 0));
            return;
        }
        for (String topic : topics) {
            pubSubBroker.unsubscribe(ctx.channel(), topic);
            session.removeSubscription(topic);
            ctx.write(subscriptionResponse(ctx, "unsubscribe", topic, session.subscriptionCount()));
        }
    }

    private static ByteBuf subscriptionResponse(ChannelHandlerContext ctx, String kind, String topic, int count) {
        List<ByteBuf> values = new ArrayList<>(3);
        values.add(RespEncoder.bulkString(ctx.alloc(), kind));
        values.add(RespEncoder.bulkString(ctx.alloc(), topic));
        values.add(RespEncoder.integer(ctx.alloc(), count));
        return encodeRawArray(ctx, values);
    }

    private static boolean isAllowedInPubSubMode(String command) {
        return command.equals("SUBSCRIBE") || command.equals("UNSUBSCRIBE")
                || command.equals("PING") || command.equals("QUIT");
    }

    private static boolean needsAofOrdering(String command) {
        return isMutation(command) || command.equals("SAVE")
                || command.equals("BGSAVE") || command.equals("BGREWRITEAOF");
    }

    private ByteBuf executeCommand(ChannelHandlerContext ctx, List<String> cmd) {
        if (cmd.isEmpty()) {
            return RespEncoder.error(ctx.alloc(), "ERR empty command");
        }
        var alloc = ctx.alloc();
        String op = cmd.get(0).toUpperCase(Locale.ROOT);

        ByteBuf response;
        try {
            response = switch (op) {
            case "HELLO" -> {
                Map<String, String> info = new LinkedHashMap<>();
                info.put("server", "veloce-cache");
                info.put("version", "0.1.0");
                info.put("proto", "3");
                info.put("mode", "sharded");
                yield RespEncoder.resp3Map(alloc, info);
            }
            case "PING" -> {
                if (cmd.size() > 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'ping'");
                if (session.inPubSubMode()) {
                    yield pubSubPing(ctx, cmd.size() == 2 ? cmd.get(1) : null);
                }
                yield cmd.size() > 1
                        ? RespEncoder.bulkString(alloc, cmd.get(1))
                        : RespEncoder.simpleString(alloc, "PONG");
            }
            case "ECHO" -> cmd.size() < 2
                    ? RespEncoder.error(alloc, "ERR wrong number of arguments for 'echo'")
                    : RespEncoder.bulkString(alloc, cmd.get(1));
            case "SET" -> {
                if (cmd.size() < 3) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'set'");
                }
                long expiresAt = -1;
                boolean nx = false;
                boolean xx = false;
                for (int i = 3; i < cmd.size(); i++) {
                    switch (cmd.get(i).toUpperCase(java.util.Locale.ROOT)) {
                        case "EX", "PX" -> {
                            if (++i >= cmd.size()) throw new IllegalArgumentException("expiry requires a value");
                            long amount = Long.parseLong(cmd.get(i));
                            if (amount <= 0) throw new IllegalArgumentException("expiry must be positive");
                            long multiplier = cmd.get(i - 1).equalsIgnoreCase("EX") ? 1000L : 1L;
                            expiresAt = Math.addExact(System.currentTimeMillis(), Math.multiplyExact(amount, multiplier));
                        }
                        case "NX" -> nx = true;
                        case "XX" -> xx = true;
                        default -> throw new IllegalArgumentException("syntax error");
                    }
                }
                if (nx && xx) throw new IllegalArgumentException("syntax error");
                yield store.set(cmd.get(1), cmd.get(2), expiresAt, nx, xx)
                        ? RespEncoder.simpleString(alloc, "OK") : RespEncoder.bulkString(alloc, null);
            }
            case "GET" -> {
                if (cmd.size() != 2) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'get'");
                }
                yield RespEncoder.bulkString(alloc, store.get(cmd.get(1)));
            }
            case "DEL" -> {
                if (cmd.size() < 2) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'del'");
                }
                yield RespEncoder.integer(alloc,
                        store.del(cmd.subList(1, cmd.size()).toArray(new String[0])));
            }
            case "EXISTS" -> {
                if (cmd.size() < 2) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'exists'");
                }
                yield RespEncoder.integer(alloc,
                        store.exists(cmd.subList(1, cmd.size()).toArray(new String[0])));
            }
            case "INCR" -> handleIncr(ctx, cmd, 1L);
            case "DECR" -> handleIncr(ctx, cmd, -1L);
            case "MSET" -> {
                if (cmd.size() < 3 || (cmd.size() - 1) % 2 != 0) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'mset'");
                }
                Map<String, String> valuesToSet = new LinkedHashMap<>();
                for (int i = 1; i < cmd.size(); i += 2) {
                    valuesToSet.put(cmd.get(i), cmd.get(i + 1));
                }
                store.mset(valuesToSet);
                for (int i = 1; i < cmd.size(); i += 2) {
                    if (aofLogger != null) aofLogger.append(List.of("SET", cmd.get(i), cmd.get(i + 1)));
                }
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "MGET" -> {
                if (cmd.size() < 2) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'mget'");
                }
                List<String> keys = cmd.subList(1, cmd.size());
                Map<String, String> found = store.mget(keys);
                List<String> values = new ArrayList<>(keys.size());
                for (String key : keys) values.add(found.get(key));
                yield RespEncoder.array(alloc, values);
            }
            case "DBSIZE" -> RespEncoder.integer(alloc, store.dbSize());
            case "FLUSHALL" -> {
                store.flushAll();
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "EXPIRE", "PEXPIRE" -> {
                if (cmd.size() != 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments");
                long amount = Long.parseLong(cmd.get(2));
                long multiplier = op.equals("EXPIRE") ? 1000L : 1L;
                long expiresAt = Math.addExact(System.currentTimeMillis(), Math.multiplyExact(amount, multiplier));
                yield RespEncoder.integer(alloc, store.expireAt(cmd.get(1), expiresAt));
            }
            case "PEXPIREAT" -> {
                if (cmd.size() != 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments");
                yield RespEncoder.integer(alloc, store.expireAt(cmd.get(1), Long.parseLong(cmd.get(2))));
            }
            case "TTL", "PTTL" -> {
                if (cmd.size() != 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments");
                yield RespEncoder.integer(alloc, store.ttl(cmd.get(1), op.equals("PTTL")));
            }
            case "PERSIST" -> {
                if (cmd.size() != 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments");
                yield RespEncoder.integer(alloc, store.persist(cmd.get(1)));
            }
            case "SAVE" -> {
                if (snapshotter == null) yield RespEncoder.error(alloc, "ERR persistence is not configured");
                if (aofLogger == null) {
                    snapshotter.save(store);
                } else {
                    synchronized (AOF_COMMAND_LOCK) {
                        snapshotter.save(store);
                    }
                }
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "BGSAVE" -> {
                if (snapshotter == null) yield RespEncoder.error(alloc, "ERR persistence is not configured");
                var completion = backgroundSaveSnapshot();
                completion.whenComplete((ignored, failure) -> {
                    if (failure != null) System.err.println("Background RDB save failed: " + failure.getMessage());
                });
                yield RespEncoder.simpleString(alloc, "Background saving started");
            }
            case "LASTSAVE" -> snapshotter == null
                    ? RespEncoder.integer(alloc, 0)
                    : RespEncoder.integer(alloc, snapshotter.lastSave());
            case "BGREWRITEAOF" -> {
                if (aofLogger == null) yield RespEncoder.error(alloc, "ERR AOF is not configured");
                synchronized (AOF_COMMAND_LOCK) {
                    List<List<String>> snapshot = aofSnapshotCommands(store.snapshotEntries());
                    aofLogger.rewriteAsync(() -> snapshot).whenComplete((ignored, failure) -> {
                        if (failure != null) System.err.println("AOF rewrite failed: " + failure.getMessage());
                    });
                }
                yield RespEncoder.simpleString(alloc, "Background append only file rewriting started");
            }
            case "INFO" -> {
                String info = "# Server\r\nveloce_version:0.1.0\r\nshards:" + store.getShardCount()
                        + "\r\n# Stats\r\ntotal_commands_processed:" + store.getTotalCommands()
                        + "\r\n# Keyspace\r\nkeys:" + store.dbSize() + "\r\n";
                yield RespEncoder.bulkString(alloc, info);
            }
            case "COMMAND" -> RespEncoder.simpleString(alloc, "OK");

            case "LPUSH" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'lpush'");
                yield RespEncoder.integer(alloc, store.push(cmd.get(1), true, cmd.subList(2, cmd.size())));
            }
            case "RPUSH" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'rpush'");
                yield RespEncoder.integer(alloc, store.push(cmd.get(1), false, cmd.subList(2, cmd.size())));
            }
            case "LPOP" -> {
                if (cmd.size() < 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'lpop'");
                yield RespEncoder.bulkString(alloc, store.pop(cmd.get(1), true));
            }
            case "RPOP" -> {
                if (cmd.size() < 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'rpop'");
                yield RespEncoder.bulkString(alloc, store.pop(cmd.get(1), false));
            }
            case "LRANGE" -> {
                if (cmd.size() < 4) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'lrange'");
                yield RespEncoder.array(alloc, store.lrange(cmd.get(1),
                        Integer.parseInt(cmd.get(2)), Integer.parseInt(cmd.get(3))));
            }
            case "LLEN" -> {
                if (cmd.size() < 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'llen'");
                yield RespEncoder.integer(alloc, store.llen(cmd.get(1)));
            }

            case "HSET" -> {
                if (cmd.size() < 4 || (cmd.size() - 2) % 2 != 0)
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'hset'");
                Map<String, String> fields = new LinkedHashMap<>();
                for (int i = 2; i < cmd.size(); i += 2) fields.put(cmd.get(i), cmd.get(i + 1));
                yield RespEncoder.integer(alloc, store.hset(cmd.get(1), fields));
            }
            case "HGET" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'hget'");
                yield RespEncoder.bulkString(alloc, store.hget(cmd.get(1), cmd.get(2)));
            }
            case "HDEL" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'hdel'");
                yield RespEncoder.integer(alloc, store.hdel(cmd.get(1), cmd.subList(2, cmd.size())));
            }
            case "HGETALL" -> {
                if (cmd.size() < 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'hgetall'");
                yield RespEncoder.array(alloc, store.hgetall(cmd.get(1)));
            }

            case "SADD" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'sadd'");
                yield RespEncoder.integer(alloc, store.sadd(cmd.get(1), cmd.subList(2, cmd.size())));
            }
            case "SREM" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'srem'");
                yield RespEncoder.integer(alloc, store.srem(cmd.get(1), cmd.subList(2, cmd.size())));
            }
            case "SMEMBERS" -> {
                if (cmd.size() < 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'smembers'");
                yield RespEncoder.array(alloc, store.smembers(cmd.get(1)));
            }
            case "SISMEMBER" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'sismember'");
                yield RespEncoder.integer(alloc, store.sismember(cmd.get(1), cmd.get(2)));
            }

            case "ZADD" -> {
                if (cmd.size() < 4 || (cmd.size() - 2) % 2 != 0)
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'zadd'");
                Map<String, Double> entries = new LinkedHashMap<>();
                for (int i = 2; i < cmd.size(); i += 2) {
                    entries.put(cmd.get(i + 1), Double.parseDouble(cmd.get(i)));
                }
                yield RespEncoder.integer(alloc, store.zadd(cmd.get(1), entries));
            }
            case "ZRANGE" -> {
                if (cmd.size() < 4) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'zrange'");
                boolean withScores = cmd.size() >= 5 && cmd.get(4).equalsIgnoreCase("WITHSCORES");
                yield RespEncoder.array(alloc, store.zrange(cmd.get(1),
                        Integer.parseInt(cmd.get(2)), Integer.parseInt(cmd.get(3)), withScores));
            }
            case "ZSCORE" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'zscore'");
                yield RespEncoder.bulkString(alloc, store.zscore(cmd.get(1), cmd.get(2)));
            }
            case "ZRANK" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'zrank'");
                Long rank = store.zrank(cmd.get(1), cmd.get(2));
                yield rank == null ? RespEncoder.bulkString(alloc, null) : RespEncoder.integer(alloc, rank);
            }
            case "ZREM" -> {
                if (cmd.size() < 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'zrem'");
                yield RespEncoder.integer(alloc, store.zrem(cmd.get(1), cmd.subList(2, cmd.size())));
            }
            case "PUBLISH" -> {
                if (cmd.size() != 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'publish'");
                yield RespEncoder.integer(alloc, pubSubBroker.publish(cmd.get(1), cmd.get(2)));
            }
            case "XADD" -> {
                if (cmd.size() < 5 || (cmd.size() - 3) % 2 != 0) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'xadd'");
                }
                Map<String, String> fields = new LinkedHashMap<>();
                for (int i = 3; i < cmd.size(); i += 2) fields.put(cmd.get(i), cmd.get(i + 1));
                String id = store.xadd(cmd.get(1), cmd.get(2), fields);
                if (aofLogger != null) {
                    List<String> reconstruction = new ArrayList<>(cmd);
                    reconstruction.set(2, id);
                    aofLogger.append(reconstruction);
                }
                yield RespEncoder.bulkString(alloc, id);
            }
            case "XLEN" -> {
                if (cmd.size() != 2) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'xlen'");
                yield RespEncoder.integer(alloc, store.xlen(cmd.get(1)));
            }
            case "XRANGE" -> {
                if (cmd.size() != 4 && cmd.size() != 6) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'xrange'");
                }
                int count = 0;
                if (cmd.size() == 6) {
                    if (!cmd.get(4).equalsIgnoreCase("COUNT")) throw new IllegalArgumentException("syntax error");
                    count = positiveCount(cmd.get(5));
                }
                List<EventStream.Entry> entries = store.xrange(cmd.get(1),
                        rangeBound(cmd.get(2)), rangeBound(cmd.get(3)), count);
                yield encodeStreamEntries(ctx, entries);
            }
            case "XREAD" -> {
                int index = 1;
                int count = 0;
                if (index < cmd.size() && cmd.get(index).equalsIgnoreCase("COUNT")) {
                    if (index + 1 >= cmd.size()) throw new IllegalArgumentException("COUNT requires a value");
                    count = positiveCount(cmd.get(index + 1));
                    index += 2;
                }
                if (index + 3 != cmd.size() || !cmd.get(index).equalsIgnoreCase("STREAMS")) {
                    throw new IllegalArgumentException("syntax error");
                }
                List<EventStream.Entry> entries = store.xread(cmd.get(index + 1),
                        StreamId.parse(cmd.get(index + 2)), count);
                yield entries.isEmpty() ? nilArray(ctx) : encodeXRead(ctx, cmd.get(index + 1), entries);
            }
            case "VADD" -> {
                if (cmd.size() < 4) throw new IllegalArgumentException("wrong number of arguments for 'vadd'");
                if (aiCommandService == null) yield RespEncoder.error(alloc, "ERR AI commands are not configured");
                aiCommandService.add(cmd.get(1), cmd.get(2), parseVector(cmd, 3));
                yield RespEncoder.integer(alloc, 1);
            }
            case "VSEARCH" -> {
                if (cmd.size() < 4) throw new IllegalArgumentException("wrong number of arguments for 'vsearch'");
                if (aiCommandService == null) yield RespEncoder.error(alloc, "ERR AI commands are not configured");
                int topK = Integer.parseInt(cmd.get(2));
                if (topK < 0) throw new IllegalArgumentException("topK cannot be negative");
                List<String> results = new ArrayList<>();
                for (HnswIndex.SearchResult result : aiCommandService.search(
                        cmd.get(1), topK, parseVector(cmd, 3))) {
                    results.add(result.id());
                    results.add(String.format(Locale.ROOT, "%.4f", result.score()));
                }
                yield RespEncoder.array(alloc, results);
            }
            case "VDEL" -> {
                if (cmd.size() != 3) throw new IllegalArgumentException("wrong number of arguments for 'vdel'");
                if (aiCommandService == null) yield RespEncoder.error(alloc, "ERR AI commands are not configured");
                yield RespEncoder.integer(alloc, aiCommandService.delete(cmd.get(1), cmd.get(2)) ? 1 : 0);
            }
            case "SEMANTIC.SET" -> {
                if (cmd.size() != 3 && cmd.size() != 5) {
                    throw new IllegalArgumentException("wrong number of arguments for 'semantic.set'");
                }
                if (aiCommandService == null) yield RespEncoder.error(alloc, "ERR AI commands are not configured");
                long ttlMillis = 0;
                if (cmd.size() == 5) {
                    if (!cmd.get(3).equalsIgnoreCase("EX")) {
                        throw new IllegalArgumentException("expected EX seconds");
                    }
                    long seconds = Long.parseLong(cmd.get(4));
                    if (seconds <= 0) throw new IllegalArgumentException("expiry must be positive");
                    ttlMillis = Math.multiplyExact(seconds, 1000L);
                }
                aiCommandService.semanticSet(cmd.get(1), cmd.get(2), ttlMillis);
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "SEMANTIC.GET" -> {
                if (cmd.size() != 2 && cmd.size() != 4) {
                    throw new IllegalArgumentException("wrong number of arguments for 'semantic.get'");
                }
                if (aiCommandService == null) yield RespEncoder.error(alloc, "ERR AI commands are not configured");
                float threshold = 0.88f;
                if (cmd.size() == 4) {
                    if (!cmd.get(2).equalsIgnoreCase("THRESHOLD")) {
                        throw new IllegalArgumentException("expected THRESHOLD value");
                    }
                    threshold = Float.parseFloat(cmd.get(3));
                }
                yield RespEncoder.bulkString(alloc, aiCommandService.semanticGet(cmd.get(1), threshold));
            }
            case "REPLICAOF" -> {
                if (replicationManager == null) yield RespEncoder.error(alloc, "ERR replication is not configured");
                if (cmd.size() == 3 && cmd.get(1).equalsIgnoreCase("NO")
                        && cmd.get(2).equalsIgnoreCase("ONE")) {
                    replicationManager.promoteToMaster();
                    yield RespEncoder.simpleString(alloc, "OK");
                }
                if (cmd.size() != 3) {
                    yield RespEncoder.error(alloc, "ERR usage: REPLICAOF <host> <port> | REPLICAOF NO ONE");
                }
                int port = Integer.parseInt(cmd.get(2));
                replicationManager.replicateOf(cmd.get(1), port);
                if (gossipClusterService != null) gossipClusterService.addPeer(cmd.get(1), port);
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "REPLCONF" -> {
                if (replicationManager == null) yield RespEncoder.error(alloc, "ERR replication is not configured");
                if (cmd.size() != 3 || !cmd.get(1).equalsIgnoreCase("listening-port")) {
                    yield RespEncoder.error(alloc, "ERR unsupported REPLCONF option");
                }
                int port = Integer.parseInt(cmd.get(2));
                if (port < 1 || port > 65_535) throw new IllegalArgumentException("invalid listening port");
                replicationManager.registerReplica(ctx.channel(), port);
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "PSYNC" -> {
                if (cmd.size() != 3) yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'psync'");
                if (replicationManager == null) yield RespEncoder.error(alloc, "ERR replication is not configured");
                long offset = Long.parseLong(cmd.get(2));
                replicationManager.handlePsync(ctx, cmd.get(1), offset);
                yield alloc.buffer(0);
            }
            case "GOSSIP" -> {
                if (gossipClusterService == null) yield RespEncoder.error(alloc, "ERR cluster is not configured");
                yield gossipClusterService.handleGossip(ctx, cmd);
            }
            case "VOTE_REQ" -> {
                if (gossipClusterService == null) yield RespEncoder.error(alloc, "ERR cluster is not configured");
                yield gossipClusterService.handleVoteRequest(ctx, cmd);
            }
            case "CLUSTER" -> {
                if (gossipClusterService == null) yield RespEncoder.error(alloc, "ERR cluster is not configured");
                if (cmd.size() != 4 || !cmd.get(1).equalsIgnoreCase("MEET")) {
                    yield RespEncoder.error(alloc, "ERR usage: CLUSTER MEET <host> <port>");
                }
                int port = Integer.parseInt(cmd.get(3));
                gossipClusterService.addPeer(cmd.get(2), port);
                yield RespEncoder.simpleString(alloc, "OK");
            }
            default -> RespEncoder.error(alloc, "ERR unknown command '" + op + "'");
            };
        } catch (WrongTypeException e) {
            response = RespEncoder.error(alloc, e.getMessage());
        } catch (NumberFormatException e) {
            response = RespEncoder.error(alloc, "ERR value is not a valid integer or float");
        } catch (OutOfMemoryCommandException e) {
            response = RespEncoder.error(alloc, e.getMessage());
        } catch (ArithmeticException | IllegalArgumentException e) {
            response = RespEncoder.error(alloc, "ERR " + e.getMessage());
        } catch (IOException e) {
            response = RespEncoder.error(alloc, "ERR persistence operation failed");
            System.err.println("Persistence operation failed: " + e.getMessage());
        } catch (IllegalStateException e) {
            response = RespEncoder.error(alloc, "ERR persistence write failed");
            System.err.println("Persistence write failed: " + e.getMessage());
        }

        if (aofLogger != null && isAofMutation(op) && !op.equals("MSET") && !op.equals("XADD") && response.isReadable()
                && response.getByte(response.readerIndex()) != '-') {
            if (!op.equals("SET") || response.getByte(response.readerIndex()) == '+') {
                try {
                    aofLogger.appendBatch(commandsForAof(op, cmd));
                } catch (RuntimeException exception) {
                    response.release();
                    response = RespEncoder.error(alloc, "ERR persistence write failed");
                    System.err.println("AOF append failed: " + exception.getMessage());
                }
            }
        }
        if (replicationManager != null && isMutation(op) && response.isReadable()
                && response.getByte(response.readerIndex()) != '-'
                && (!op.equals("SET") || response.getByte(response.readerIndex()) == '+')) {
            for (List<String> replicatedCommand : commandsForReplication(op, cmd, response)) {
                replicationManager.propagate(replicatedCommand, ctx.channel());
            }
        }
        return response;
    }

    private List<List<String>> commandsForReplication(String op, List<String> cmd, ByteBuf response) {
        if (op.equals("SET")) {
            List<List<String>> commands = new ArrayList<>();
            commands.add(List.of("SET", cmd.get(1), cmd.get(2)));
            long expiresAt = store.getExpireAt(cmd.get(1));
            if (expiresAt > 0) commands.add(List.of("PEXPIREAT", cmd.get(1), Long.toString(expiresAt)));
            return commands;
        }
        if (op.equals("EXPIRE") || op.equals("PEXPIRE") || op.equals("PEXPIREAT")) {
            long expiresAt = store.getExpireAt(cmd.get(1));
            return expiresAt > 0
                    ? List.of(List.of("PEXPIREAT", cmd.get(1), Long.toString(expiresAt)))
                    : List.of(List.of("DEL", cmd.get(1)));
        }
        if (op.equals("XADD")) {
            String generatedId = bulkStringValue(response);
            List<String> replicated = new ArrayList<>(cmd);
            replicated.set(2, generatedId);
            return List.of(List.copyOf(replicated));
        }
        return List.of(cmd);
    }

    private static String bulkStringValue(ByteBuf response) {
        int start = response.readerIndex();
        int end = response.writerIndex();
        if (response.getByte(start) != '$') throw new IllegalStateException("Expected bulk-string response");
        int lineEnd = response.indexOf(start, end, (byte) '\n');
        if (lineEnd < 0) throw new IllegalStateException("Malformed bulk-string response");
        int length = Integer.parseInt(response.toString(start + 1, lineEnd - start - 2, StandardCharsets.US_ASCII));
        int valueStart = lineEnd + 1;
        if (length < 0 || valueStart + length > end) throw new IllegalStateException("Malformed bulk-string response");
        return response.toString(valueStart, length, StandardCharsets.UTF_8);
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        ctx.flush();
    }

    private ByteBuf handleIncr(ChannelHandlerContext ctx, List<String> cmd, long delta) {
        if (cmd.size() != 2) {
            return RespEncoder.error(ctx.alloc(), "ERR wrong number of arguments");
        }
        try {
            return RespEncoder.integer(ctx.alloc(), store.incrBy(cmd.get(1), delta));
        } catch (NumberFormatException | ArithmeticException e) {
            return RespEncoder.error(ctx.alloc(), "ERR value is not an integer or out of range");
        }
    }

    private static int positiveCount(String value) {
        int count = Integer.parseInt(value);
        if (count <= 0) throw new IllegalArgumentException("COUNT must be positive");
        return count;
    }

    private static float[] parseVector(List<String> command, int start) {
        float[] vector = new float[command.size() - start];
        for (int i = start; i < command.size(); i++) {
            float value = Float.parseFloat(command.get(i));
            if (!Float.isFinite(value)) throw new IllegalArgumentException("vector values must be finite");
            vector[i - start] = value;
        }
        if (vector.length == 0) throw new IllegalArgumentException("vector cannot be empty");
        return vector;
    }

    private static StreamId rangeBound(String value) {
        if (value.equals("-")) return new StreamId(0, 0);
        if (value.equals("+")) return new StreamId(Long.MAX_VALUE, Long.MAX_VALUE);
        return StreamId.parse(value);
    }

    private static ByteBuf pubSubPing(ChannelHandlerContext ctx, String message) {
        return RespEncoder.array(ctx.alloc(), List.of("pong", message == null ? "" : message));
    }

    private static ByteBuf encodeStreamEntries(ChannelHandlerContext ctx, List<EventStream.Entry> entries) {
        List<ByteBuf> encoded = new ArrayList<>(entries.size());
        for (EventStream.Entry entry : entries) encoded.add(encodeStreamEntry(ctx, entry));
        return encodeRawArray(ctx, encoded);
    }

    private static ByteBuf encodeStreamEntry(ChannelHandlerContext ctx, EventStream.Entry entry) {
        List<String> fields = new ArrayList<>(entry.fields().size() * 2);
        entry.fields().forEach((field, value) -> {
            fields.add(field);
            fields.add(value);
        });
        List<ByteBuf> encoded = new ArrayList<>(2);
        encoded.add(RespEncoder.bulkString(ctx.alloc(), entry.id().toString()));
        encoded.add(RespEncoder.array(ctx.alloc(), fields));
        return encodeRawArray(ctx, encoded);
    }

    private static ByteBuf encodeXRead(ChannelHandlerContext ctx, String key, List<EventStream.Entry> entries) {
        ByteBuf encodedEntries = encodeStreamEntries(ctx, entries);
        List<ByteBuf> stream = new ArrayList<>(2);
        stream.add(RespEncoder.bulkString(ctx.alloc(), key));
        stream.add(encodedEntries);
        List<ByteBuf> result = new ArrayList<>(1);
        result.add(encodeRawArray(ctx, stream));
        return encodeRawArray(ctx, result);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        pubSubBroker.unsubscribeAll(ctx.channel());
        session.clearSubscriptions();
        requestQueue.clear();
        if (replicationManager != null) replicationManager.removeReplica(ctx.channel());
        super.channelInactive(ctx);
    }

    private static boolean isMutation(String command) {
        return switch (command) {
            case "SET", "MSET", "INCR", "DECR", "DEL", "FLUSHALL",
                    "LPUSH", "RPUSH", "LPOP", "RPOP", "HSET", "HDEL",
                    "SADD", "SREM", "ZADD", "ZREM", "EXPIRE", "PEXPIRE",
                    "PEXPIREAT", "PERSIST", "XADD", "VADD", "VDEL", "SEMANTIC.SET" -> true;
            default -> false;
        };
    }

    private static boolean isAofMutation(String command) {
        return isMutation(command) && !command.equals("VADD") && !command.equals("VDEL")
                && !command.equals("SEMANTIC.SET");
    }

    private java.util.concurrent.CompletableFuture<Void> backgroundSaveSnapshot() {
        return snapshotter.saveAsync(() -> {
            synchronized (AOF_COMMAND_LOCK) {
                return store.executeAtomically(store::snapshotEntries);
            }
        });
    }

    private List<List<String>> commandsForAof(String op, List<String> cmd) {
        if (op.equals("SET")) {
            List<List<String>> commands = new ArrayList<>();
            commands.add(List.of("SET", cmd.get(1), cmd.get(2)));
            long expiresAt = store.getExpireAt(cmd.get(1));
            if (expiresAt > 0) commands.add(List.of("PEXPIREAT", cmd.get(1), Long.toString(expiresAt)));
            return commands;
        }
        if (op.equals("EXPIRE") || op.equals("PEXPIRE") || op.equals("PEXPIREAT")) {
            long expiresAt = store.getExpireAt(cmd.get(1));
            return expiresAt > 0
                    ? List.of(List.of("PEXPIREAT", cmd.get(1), Long.toString(expiresAt)))
                    : List.of(List.of("DEL", cmd.get(1)));
        }
        return List.of(cmd);
    }

    public static List<List<String>> aofSnapshotCommands(List<ShardedStore.EntrySnapshot> entries) {
        List<List<String>> commands = new ArrayList<>();
        commands.add(List.of("FLUSHALL"));
        for (ShardedStore.EntrySnapshot entry : entries) {
            switch (entry.value()) {
                case com.dhruv.velocecache.store.CacheValue.StringVal string ->
                        commands.add(List.of("SET", entry.key(), string.value()));
                case com.dhruv.velocecache.store.CacheValue.ListVal list -> {
                    if (!list.list().isEmpty()) {
                        List<String> command = new ArrayList<>(list.list().size() + 2);
                        command.add("RPUSH");
                        command.add(entry.key());
                        command.addAll(list.list());
                        commands.add(command);
                    }
                }
                case com.dhruv.velocecache.store.CacheValue.HashVal hash -> {
                    if (!hash.map().isEmpty()) {
                        List<String> command = new ArrayList<>(hash.map().size() * 2 + 2);
                        command.add("HSET");
                        command.add(entry.key());
                        hash.map().forEach((field, value) -> {
                            command.add(field);
                            command.add(value);
                        });
                        commands.add(command);
                    }
                }
                case com.dhruv.velocecache.store.CacheValue.SetVal set -> {
                    if (!set.set().isEmpty()) {
                        List<String> command = new ArrayList<>(set.set().size() + 2);
                        command.add("SADD");
                        command.add(entry.key());
                        command.addAll(set.set());
                        commands.add(command);
                    }
                }
                case com.dhruv.velocecache.store.CacheValue.ZSetVal zset -> {
                    List<String> zsetEntries = zset.zset().range(0, -1, true);
                    if (!zsetEntries.isEmpty()) {
                        List<String> command = new ArrayList<>(zsetEntries.size() + 2);
                        command.add("ZADD");
                        command.add(entry.key());
                        for (int i = 0; i < zsetEntries.size(); i += 2) {
                            command.add(zsetEntries.get(i + 1));
                            command.add(zsetEntries.get(i));
                        }
                        commands.add(command);
                    }
                }
                case com.dhruv.velocecache.store.CacheValue.StreamVal stream -> {
                    for (EventStream.Entry event : stream.stream().entries()) {
                        List<String> command = new ArrayList<>(event.fields().size() * 2 + 3);
                        command.add("XADD");
                        command.add(entry.key());
                        command.add(event.id().toString());
                        event.fields().forEach((field, value) -> {
                            command.add(field);
                            command.add(value);
                        });
                        commands.add(command);
                    }
                }
            }
            if (entry.expiresAt() != -1) {
                commands.add(List.of("PEXPIREAT", entry.key(), Long.toString(entry.expiresAt())));
            }
        }
        return commands;
    }
}
