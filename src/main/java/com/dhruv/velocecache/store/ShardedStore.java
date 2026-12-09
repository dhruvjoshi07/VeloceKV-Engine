package com.dhruv.velocecache.store;

import com.dhruv.velocecache.store.CacheValue.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class ShardedStore {
    private final ConcurrentHashMap<String, CacheValue>[] shards;
    private final int mask;
    private final AtomicLong totalCommands = new AtomicLong();

    @SuppressWarnings("unchecked")
    public ShardedStore(int requestedShards) {
        if (requestedShards <= 0) {
            throw new IllegalArgumentException("requestedShards must be greater than zero");
        }
        int numShards = 1;
        while (numShards < requestedShards) {
            numShards <<= 1;
        }
        this.shards = new ConcurrentHashMap[numShards];
        this.mask = numShards - 1;
        for (int i = 0; i < numShards; i++) {
            shards[i] = new ConcurrentHashMap<>();
        }
    }

    private ConcurrentHashMap<String, CacheValue> shardFor(String key) {
        totalCommands.incrementAndGet();
        int hash = crc16(key.getBytes(StandardCharsets.UTF_8));
        return shards[hash & mask];
    }

    public void set(String key, String value) {
        shardFor(key).put(key, new StringVal(value));
    }

    public String get(String key) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return null;
        if (value instanceof StringVal string) return string.value();
        throw new WrongTypeException();
    }

    public int del(String... keys) {
        int count = 0;
        for (String key : keys) {
            if (shardFor(key).remove(key) != null) {
                count++;
            }
        }
        return count;
    }

    public int exists(String... keys) {
        int count = 0;
        for (String key : keys) {
            if (shardFor(key).containsKey(key)) {
                count++;
            }
        }
        return count;
    }

    public long incrBy(String key, long delta) {
        AtomicLong updated = new AtomicLong();
        shardFor(key).compute(key, (ignored, value) -> {
            if (value != null && !(value instanceof StringVal)) throw new WrongTypeException();
            long current = value == null ? 0L : Long.parseLong(((StringVal) value).value());
            long next = Math.addExact(current, delta);
            updated.set(next);
            return new StringVal(Long.toString(next));
        });
        return updated.get();
    }

    public int push(String key, boolean left, List<String> values) {
        AtomicInteger size = new AtomicInteger();
        shardFor(key).compute(key, (ignored, value) -> {
            Deque<String> deque;
            if (value == null) deque = new ArrayDeque<>();
            else if (value instanceof ListVal list) deque = list.list();
            else throw new WrongTypeException();
            for (String item : values) {
                if (left) deque.addFirst(item);
                else deque.addLast(item);
            }
            size.set(deque.size());
            return new ListVal(deque);
        });
        return size.get();
    }

    public String pop(String key, boolean left) {
        AtomicReference<String> popped = new AtomicReference<>();
        shardFor(key).computeIfPresent(key, (ignored, value) -> {
            if (!(value instanceof ListVal list)) throw new WrongTypeException();
            Deque<String> deque = list.list();
            popped.set(left ? deque.pollFirst() : deque.pollLast());
            return deque.isEmpty() ? null : value;
        });
        return popped.get();
    }

    public List<String> lrange(String key, int start, int stop) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return List.of();
        if (!(value instanceof ListVal list)) throw new WrongTypeException();
        List<String> items = new ArrayList<>(list.list());
        int size = items.size();
        if (start < 0) start = Math.max(0, size + start);
        if (stop < 0) stop = size + stop;
        if (start > stop || start >= size) return List.of();
        stop = Math.min(stop, size - 1);
        return items.subList(start, stop + 1);
    }

    public int llen(String key) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return 0;
        if (value instanceof ListVal list) return list.list().size();
        throw new WrongTypeException();
    }

    public int hset(String key, Map<String, String> fields) {
        AtomicInteger added = new AtomicInteger();
        shardFor(key).compute(key, (ignored, value) -> {
            Map<String, String> map;
            if (value == null) map = new HashMap<>();
            else if (value instanceof HashVal hash) map = hash.map();
            else throw new WrongTypeException();
            int count = 0;
            for (var entry : fields.entrySet()) {
                if (map.put(entry.getKey(), entry.getValue()) == null) count++;
            }
            added.set(count);
            return new HashVal(map);
        });
        return added.get();
    }

    public String hget(String key, String field) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return null;
        if (value instanceof HashVal hash) return hash.map().get(field);
        throw new WrongTypeException();
    }

    public int hdel(String key, List<String> fields) {
        AtomicInteger removed = new AtomicInteger();
        shardFor(key).computeIfPresent(key, (ignored, value) -> {
            if (!(value instanceof HashVal hash)) throw new WrongTypeException();
            int count = 0;
            for (String field : fields) {
                if (hash.map().remove(field) != null) count++;
            }
            removed.set(count);
            return hash.map().isEmpty() ? null : value;
        });
        return removed.get();
    }

    public List<String> hgetall(String key) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return List.of();
        if (!(value instanceof HashVal hash)) throw new WrongTypeException();
        List<String> flat = new ArrayList<>(hash.map().size() * 2);
        for (var entry : hash.map().entrySet()) {
            flat.add(entry.getKey());
            flat.add(entry.getValue());
        }
        return flat;
    }

    public int sadd(String key, List<String> members) {
        AtomicInteger added = new AtomicInteger();
        shardFor(key).compute(key, (ignored, value) -> {
            Set<String> set;
            if (value == null) set = new HashSet<>();
            else if (value instanceof SetVal setVal) set = setVal.set();
            else throw new WrongTypeException();
            int count = 0;
            for (String member : members) {
                if (set.add(member)) count++;
            }
            added.set(count);
            return new SetVal(set);
        });
        return added.get();
    }

    public int srem(String key, List<String> members) {
        AtomicInteger removed = new AtomicInteger();
        shardFor(key).computeIfPresent(key, (ignored, value) -> {
            if (!(value instanceof SetVal setVal)) throw new WrongTypeException();
            int count = 0;
            for (String member : members) {
                if (setVal.set().remove(member)) count++;
            }
            removed.set(count);
            return setVal.set().isEmpty() ? null : value;
        });
        return removed.get();
    }

    public List<String> smembers(String key) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return List.of();
        if (value instanceof SetVal setVal) return new ArrayList<>(setVal.set());
        throw new WrongTypeException();
    }

    public int sismember(String key, String member) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return 0;
        if (value instanceof SetVal setVal) return setVal.set().contains(member) ? 1 : 0;
        throw new WrongTypeException();
    }

    public int zadd(String key, Map<String, Double> entries) {
        AtomicInteger added = new AtomicInteger();
        shardFor(key).compute(key, (ignored, value) -> {
            SkipListZSet zset;
            if (value == null) zset = new SkipListZSet();
            else if (value instanceof ZSetVal zsetVal) zset = zsetVal.zset();
            else throw new WrongTypeException();
            int count = 0;
            for (var entry : entries.entrySet()) {
                count += zset.add(entry.getKey(), entry.getValue());
            }
            added.set(count);
            return new ZSetVal(zset);
        });
        return added.get();
    }

    public List<String> zrange(String key, int start, int stop, boolean withScores) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return List.of();
        if (value instanceof ZSetVal zsetVal) return zsetVal.zset().range(start, stop, withScores);
        throw new WrongTypeException();
    }

    public String zscore(String key, String member) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return null;
        if (!(value instanceof ZSetVal zsetVal)) throw new WrongTypeException();
        Double score = zsetVal.zset().score(member);
        if (score == null) return null;
        return score == Math.floor(score) && !Double.isInfinite(score)
                ? Long.toString((long) score.doubleValue()) : Double.toString(score);
    }

    public Long zrank(String key, String member) {
        CacheValue value = shardFor(key).get(key);
        if (value == null) return null;
        if (value instanceof ZSetVal zsetVal) return zsetVal.zset().rank(member);
        throw new WrongTypeException();
    }

    public int zrem(String key, List<String> members) {
        AtomicInteger removed = new AtomicInteger();
        shardFor(key).computeIfPresent(key, (ignored, value) -> {
            if (!(value instanceof ZSetVal zsetVal)) throw new WrongTypeException();
            int count = 0;
            for (String member : members) count += zsetVal.zset().remove(member);
            removed.set(count);
            return zsetVal.zset().size() == 0 ? null : value;
        });
        return removed.get();
    }

    public long dbSize() {
        long sum = 0;
        for (ConcurrentHashMap<String, CacheValue> shard : shards) {
            sum += shard.size();
        }
        return sum;
    }

    public void flushAll() {
        for (ConcurrentHashMap<String, CacheValue> shard : shards) {
            shard.clear();
        }
    }

    public int getShardCount() {
        return shards.length;
    }

    public long getTotalCommands() {
        return totalCommands.get();
    }

    private static int crc16(byte[] bytes) {
        int crc = 0x0000;
        for (byte b : bytes) {
            crc = ((crc << 8) & 0xFFFF)
                    ^ CRC16_TABLE[((crc >>> 8) ^ (b & 0xFF)) & 0xFF];
        }
        return crc & 0xFFFF;
    }

    private static final int[] CRC16_TABLE = new int[256];

    static {
        for (int i = 0; i < 256; i++) {
            int crc = i << 8;
            for (int j = 0; j < 8; j++) {
                crc = ((crc & 0x8000) != 0)
                        ? ((crc << 1) ^ 0x1021)
                        : (crc << 1);
                crc &= 0xFFFF;
            }
            CRC16_TABLE[i] = crc;
        }
    }
}
