package com.dhruv.velocecache.server;

import com.dhruv.velocecache.protocol.RespEncoder;
import com.dhruv.velocecache.persistence.AofLogger;
import com.dhruv.velocecache.persistence.RdbSnapshotter;
import com.dhruv.velocecache.store.OutOfMemoryCommandException;
import com.dhruv.velocecache.store.ShardedStore;
import com.dhruv.velocecache.store.WrongTypeException;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class CommandHandler extends SimpleChannelInboundHandler<List<String>> {
    private static final Object AOF_COMMAND_LOCK = new Object();

    private final ShardedStore store;
    private final AofLogger aofLogger;
    private final RdbSnapshotter snapshotter;

    public CommandHandler(ShardedStore store) {
        this(store, null, null);
    }

    public CommandHandler(ShardedStore store, AofLogger aofLogger, RdbSnapshotter snapshotter) {
        this.store = store;
        this.aofLogger = aofLogger;
        this.snapshotter = snapshotter;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, List<String> cmd) {
        if (cmd.isEmpty()) return;
        if (aofLogger != null && isMutation(cmd.get(0).toUpperCase(java.util.Locale.ROOT))) {
            synchronized (AOF_COMMAND_LOCK) {
                handleCommand(ctx, cmd);
            }
        } else {
            handleCommand(ctx, cmd);
        }
    }

    private void handleCommand(ChannelHandlerContext ctx, List<String> cmd) {
        if (cmd.isEmpty()) {
            return;
        }
        var alloc = ctx.alloc();
        String op = cmd.get(0).toUpperCase();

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
            case "PING" -> cmd.size() > 1
                    ? RespEncoder.bulkString(alloc, cmd.get(1))
                    : RespEncoder.simpleString(alloc, "PONG");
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
                var completion = aofLogger == null
                        ? snapshotter.saveAsync(store)
                        : backgroundSaveSnapshot();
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

        if (aofLogger != null && isMutation(op) && !op.equals("MSET") && response.isReadable()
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
        ctx.write(response);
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

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        ctx.close();
    }

    private static boolean isMutation(String command) {
        return switch (command) {
            case "SET", "MSET", "INCR", "DECR", "DEL", "FLUSHALL",
                    "LPUSH", "RPUSH", "LPOP", "RPOP", "HSET", "HDEL",
                    "SADD", "SREM", "ZADD", "ZREM", "EXPIRE", "PEXPIRE",
                    "PEXPIREAT", "PERSIST" -> true;
            default -> false;
        };
    }

    private java.util.concurrent.CompletableFuture<Void> backgroundSaveSnapshot() {
        return snapshotter.saveAsync(() -> {
            synchronized (AOF_COMMAND_LOCK) {
                return store.snapshotEntries();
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

    private static List<List<String>> aofSnapshotCommands(List<ShardedStore.EntrySnapshot> entries) {
        List<List<String>> commands = new ArrayList<>();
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
            }
            if (entry.expiresAt() != -1) {
                commands.add(List.of("PEXPIREAT", entry.key(), Long.toString(entry.expiresAt())));
            }
        }
        return commands;
    }
}
