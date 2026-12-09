package com.dhruv.velocecache.server;

import com.dhruv.velocecache.protocol.RespEncoder;
import com.dhruv.velocecache.store.ShardedStore;
import com.dhruv.velocecache.store.WrongTypeException;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class CommandHandler extends SimpleChannelInboundHandler<List<String>> {
    private final ShardedStore store;

    public CommandHandler(ShardedStore store) {
        this.store = store;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, List<String> cmd) {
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
                if (cmd.size() != 3) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'set'");
                }
                store.set(cmd.get(1), cmd.get(2));
                yield RespEncoder.simpleString(alloc, "OK");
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
                for (int i = 1; i < cmd.size(); i += 2) {
                    store.set(cmd.get(i), cmd.get(i + 1));
                }
                yield RespEncoder.simpleString(alloc, "OK");
            }
            case "MGET" -> {
                if (cmd.size() < 2) {
                    yield RespEncoder.error(alloc, "ERR wrong number of arguments for 'mget'");
                }
                List<String> values = new ArrayList<>(cmd.size() - 1);
                for (int i = 1; i < cmd.size(); i++) {
                    values.add(store.get(cmd.get(i)));
                }
                yield RespEncoder.array(alloc, values);
            }
            case "DBSIZE" -> RespEncoder.integer(alloc, store.dbSize());
            case "FLUSHALL" -> {
                store.flushAll();
                yield RespEncoder.simpleString(alloc, "OK");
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
}
