package com.dhruv.velocecache.store;

import com.dhruv.velocecache.store.CacheValue.*;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class ShardedStore implements AutoCloseable {
    public record EntrySnapshot(String key, CacheValue value, long expiresAt) {}

    private final ConcurrentHashMap<String, CacheEntry>[] shards;
    private final int mask;
    private final AtomicLong totalCommands = new AtomicLong();
    private final AtomicLong usedMemoryBytes = new AtomicLong();
    private final long maxMemoryBytes;
    private final EvictionPolicy evictionPolicy;
    private final ScheduledExecutorService expiryExecutor;
    private volatile Consumer<String> evictionListener = ignored -> {};

    public ShardedStore(int requestedShards) {
        this(requestedShards, 0, EvictionPolicy.ALLKEYS_LRU);
    }

    @SuppressWarnings("unchecked")
    public ShardedStore(int requestedShards, long maxMemoryBytes, EvictionPolicy evictionPolicy) {
        if (requestedShards <= 0) throw new IllegalArgumentException("requestedShards must be greater than zero");
        if (maxMemoryBytes < 0) throw new IllegalArgumentException("maxMemoryBytes cannot be negative");
        int numShards = 1;
        while (numShards < requestedShards) numShards <<= 1;
        shards = new ConcurrentHashMap[numShards];
        mask = numShards - 1;
        this.maxMemoryBytes = maxMemoryBytes;
        this.evictionPolicy = evictionPolicy;
        for (int i = 0; i < numShards; i++) shards[i] = new ConcurrentHashMap<>();

        expiryExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "veloce-expiry");
            thread.setDaemon(true);
            return thread;
        });
        expiryExecutor.scheduleWithFixedDelay(this::activeExpireSweep, 100, 100, TimeUnit.MILLISECONDS);
    }

    private ConcurrentHashMap<String, CacheEntry> shardFor(String key) {
        totalCommands.incrementAndGet();
        return shards[crc16(key.getBytes(StandardCharsets.UTF_8)) & mask];
    }

    private CacheEntry getValidEntry(ConcurrentHashMap<String, CacheEntry> shard, String key, boolean touch) {
        synchronized (shard) {
            CacheEntry entry = shard.get(key);
            if (entry == null) return null;
            if (entry.isExpired()) {
                removeEntry(shard, key, entry);
                return null;
            }
            if (touch) entry.touch();
            return entry;
        }
    }

    private void removeEntry(ConcurrentHashMap<String, CacheEntry> shard, String key, CacheEntry expected) {
        if (shard.remove(key, expected)) usedMemoryBytes.addAndGet(-expected.estimateBytes());
    }

    private void ensureCapacity(ConcurrentHashMap<String, CacheEntry> shard, String key, long newEntryBytes) {
        if (maxMemoryBytes == 0) return;
        CacheEntry existing = shard.get(key);
        long existingBytes = existing == null ? 0 : existing.estimateBytes();
        long required = usedMemoryBytes.get() - existingBytes + newEntryBytes;
        while (required > maxMemoryBytes) {
            if (evictionPolicy == EvictionPolicy.NOEVICTION) throw new OutOfMemoryCommandException();
            String victim = sampleVictim(shard, key);
            if (victim == null) throw new OutOfMemoryCommandException();
            CacheEntry removed = shard.remove(victim);
            if (removed != null) {
                usedMemoryBytes.addAndGet(-removed.estimateBytes());
                evictionListener.accept(victim);
                if (victim.equals(key)) {
                    existing = null;
                    existingBytes = 0;
                }
            }
            required = usedMemoryBytes.get() - existingBytes + newEntryBytes;
        }
    }

    private String sampleVictim(ConcurrentHashMap<String, CacheEntry> shard, String protectedKey) {
        List<String> sampled = new ArrayList<>(8);
        int seen = 0;
        for (String key : shard.keySet()) {
            if (key.equals(protectedKey)) continue;
            CacheEntry entry = getValidEntry(shard, key, false);
            if (entry == null) continue;
            if (evictionPolicy == EvictionPolicy.VOLATILE_LRU && entry.getExpiresAt() == -1L) continue;
            seen++;
            if (sampled.size() < 8) sampled.add(key);
            else {
                int replace = ThreadLocalRandom.current().nextInt(seen);
                if (replace < sampled.size()) sampled.set(replace, key);
            }
        }

        String victim = null;
        long coldestIdle = Long.MIN_VALUE;
        int lowestFrequency = Integer.MAX_VALUE;
        for (String key : sampled) {
            CacheEntry entry = getValidEntry(shard, key, false);
            if (entry == null) continue;
            if (evictionPolicy == EvictionPolicy.ALLKEYS_LFU) {
                if (entry.getLfuFreq() < lowestFrequency) {
                    lowestFrequency = entry.getLfuFreq();
                    victim = key;
                }
            } else if (entry.idleSeconds() > coldestIdle) {
                coldestIdle = entry.idleSeconds();
                victim = key;
            }
        }
        return victim;
    }

    private static CacheValue copyValue(CacheValue value) {
        return switch (value) {
            case StringVal string -> new StringVal(string.value());
            case ListVal list -> new ListVal(new ArrayDeque<>(list.list()));
            case HashVal hash -> new HashVal(new HashMap<>(hash.map()));
            case SetVal set -> new SetVal(new HashSet<>(set.set()));
            case ZSetVal zset -> new ZSetVal(zset.zset().copy());
        };
    }

    private <T extends CacheValue> void mutate(
            String key, Class<T> type, Supplier<T> emptyValue, Consumer<T> mutation) {
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry current = getValidEntry(shard, key, true);
            if (current != null && !type.isInstance(current.getValue())) throw new WrongTypeException();
            T value = current == null ? emptyValue.get() : type.cast(copyValue(current.getValue()));
            mutation.accept(value);
            long expiresAt = current == null ? -1L : current.getExpiresAt();
            CacheEntry replacement = current == null
                    ? new CacheEntry(value, expiresAt)
                    : current.copyWithValue(value);
            ensureCapacity(shard, key, replacement.estimateBytes());
            CacheEntry previous = shard.put(key, replacement);
            long previousBytes = previous == null ? 0 : previous.estimateBytes();
            usedMemoryBytes.addAndGet(replacement.estimateBytes() - previousBytes);
        }
    }

    public void set(String key, String value) {
        set(key, value, -1L, false, false);
    }

    public boolean set(String key, String value, long expiresAt, boolean nx, boolean xx) {
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry existing = getValidEntry(shard, key, false);
            if (nx && existing != null || xx && existing == null) return false;
            CacheEntry replacement = new CacheEntry(new StringVal(value), expiresAt);
            ensureCapacity(shard, key, replacement.estimateBytes());
            CacheEntry previous = shard.put(key, replacement);
            usedMemoryBytes.addAndGet(replacement.estimateBytes() - (previous == null ? 0 : previous.estimateBytes()));
            return true;
        }
    }

    public String get(String key) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return null;
        if (entry.getValue() instanceof StringVal string) return string.value();
        throw new WrongTypeException();
    }

    public int del(String... keys) {
        int count = 0;
        for (String key : keys) {
            ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
            synchronized (shard) {
                CacheEntry entry = getValidEntry(shard, key, false);
                if (entry != null) {
                    removeEntry(shard, key, entry);
                    count++;
                }
            }
        }
        return count;
    }

    public int exists(String... keys) {
        int count = 0;
        for (String key : keys) if (getValidEntry(shardFor(key), key, true) != null) count++;
        return count;
    }

    public long incrBy(String key, long delta) {
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry current = getValidEntry(shard, key, true);
            if (current != null && !(current.getValue() instanceof StringVal)) throw new WrongTypeException();
            long oldValue = current == null ? 0 : Long.parseLong(((StringVal) current.getValue()).value());
            long nextValue = Math.addExact(oldValue, delta);
            CacheEntry replacement = current == null
                    ? new CacheEntry(new StringVal(Long.toString(nextValue)), -1L)
                    : current.copyWithValue(new StringVal(Long.toString(nextValue)));
            ensureCapacity(shard, key, replacement.estimateBytes());
            CacheEntry previous = shard.put(key, replacement);
            usedMemoryBytes.addAndGet(replacement.estimateBytes() - (previous == null ? 0 : previous.estimateBytes()));
            return nextValue;
        }
    }

    public int push(String key, boolean left, List<String> values) {
        AtomicInteger size = new AtomicInteger();
        mutate(key, ListVal.class, () -> new ListVal(new ArrayDeque<>()), list -> {
            for (String item : values) {
                if (left) list.list().addFirst(item);
                else list.list().addLast(item);
            }
            size.set(list.list().size());
        });
        return size.get();
    }

    public String pop(String key, boolean left) {
        AtomicReference<String> result = new AtomicReference<>();
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry current = getValidEntry(shard, key, true);
            if (current == null) return null;
            if (!(current.getValue() instanceof ListVal listValue)) throw new WrongTypeException();
            ListVal updated = new ListVal(new ArrayDeque<>(listValue.list()));
            result.set(left ? updated.list().pollFirst() : updated.list().pollLast());
            if (updated.list().isEmpty()) removeEntry(shard, key, current);
            else {
                CacheEntry replacement = current.copyWithValue(updated);
                shard.put(key, replacement);
                usedMemoryBytes.addAndGet(replacement.estimateBytes() - current.estimateBytes());
            }
        }
        return result.get();
    }

    public List<String> lrange(String key, int start, int stop) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return List.of();
        if (!(entry.getValue() instanceof ListVal list)) throw new WrongTypeException();
        List<String> items = new ArrayList<>(list.list());
        int size = items.size();
        if (start < 0) start = Math.max(0, size + start);
        if (stop < 0) stop = size + stop;
        if (start > stop || start >= size) return List.of();
        return new ArrayList<>(items.subList(start, Math.min(stop, size - 1) + 1));
    }

    public int llen(String key) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return 0;
        if (entry.getValue() instanceof ListVal list) return list.list().size();
        throw new WrongTypeException();
    }

    public int hset(String key, Map<String, String> fields) {
        AtomicInteger added = new AtomicInteger();
        mutate(key, HashVal.class, () -> new HashVal(new HashMap<>()), hash -> {
            for (var entry : fields.entrySet()) if (hash.map().put(entry.getKey(), entry.getValue()) == null) added.incrementAndGet();
        });
        return added.get();
    }

    public String hget(String key, String field) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return null;
        if (entry.getValue() instanceof HashVal hash) return hash.map().get(field);
        throw new WrongTypeException();
    }

    public int hdel(String key, List<String> fields) {
        AtomicInteger removed = new AtomicInteger();
        mutateExisting(key, HashVal.class, hash -> {
            for (String field : fields) if (hash.map().remove(field) != null) removed.incrementAndGet();
        });
        return removed.get();
    }

    public List<String> hgetall(String key) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return List.of();
        if (!(entry.getValue() instanceof HashVal hash)) throw new WrongTypeException();
        List<String> flat = new ArrayList<>(hash.map().size() * 2);
        hash.map().forEach((field, value) -> { flat.add(field); flat.add(value); });
        return flat;
    }

    public int sadd(String key, List<String> members) {
        AtomicInteger added = new AtomicInteger();
        mutate(key, SetVal.class, () -> new SetVal(new HashSet<>()), set -> {
            for (String member : members) if (set.set().add(member)) added.incrementAndGet();
        });
        return added.get();
    }

    public int srem(String key, List<String> members) {
        AtomicInteger removed = new AtomicInteger();
        mutateExisting(key, SetVal.class, set -> {
            for (String member : members) if (set.set().remove(member)) removed.incrementAndGet();
        });
        return removed.get();
    }

    public List<String> smembers(String key) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return List.of();
        if (entry.getValue() instanceof SetVal set) return new ArrayList<>(set.set());
        throw new WrongTypeException();
    }

    public int sismember(String key, String member) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return 0;
        if (entry.getValue() instanceof SetVal set) return set.set().contains(member) ? 1 : 0;
        throw new WrongTypeException();
    }

    public int zadd(String key, Map<String, Double> entries) {
        AtomicInteger added = new AtomicInteger();
        mutate(key, ZSetVal.class, () -> new ZSetVal(new SkipListZSet()), zset -> {
            entries.forEach((member, score) -> added.addAndGet(zset.zset().add(member, score)));
        });
        return added.get();
    }

    public List<String> zrange(String key, int start, int stop, boolean withScores) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return List.of();
        if (entry.getValue() instanceof ZSetVal zset) return zset.zset().range(start, stop, withScores);
        throw new WrongTypeException();
    }

    public String zscore(String key, String member) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return null;
        if (!(entry.getValue() instanceof ZSetVal zset)) throw new WrongTypeException();
        Double score = zset.zset().score(member);
        if (score == null) return null;
        return score == Math.floor(score) && !Double.isInfinite(score)
                ? Long.toString((long) score.doubleValue()) : Double.toString(score);
    }

    public Long zrank(String key, String member) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return null;
        if (entry.getValue() instanceof ZSetVal zset) return zset.zset().rank(member);
        throw new WrongTypeException();
    }

    public int zrem(String key, List<String> members) {
        AtomicInteger removed = new AtomicInteger();
        mutateExisting(key, ZSetVal.class, zset -> members.forEach(member -> removed.addAndGet(zset.zset().remove(member))));
        return removed.get();
    }

    private <T extends CacheValue> void mutateExisting(String key, Class<T> type, Consumer<T> mutation) {
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry current = getValidEntry(shard, key, true);
            if (current == null) return;
            if (!type.isInstance(current.getValue())) throw new WrongTypeException();
            T updated = type.cast(copyValue(current.getValue()));
            mutation.accept(updated);
            boolean empty = updated instanceof HashVal hash && hash.map().isEmpty()
                    || updated instanceof SetVal set && set.set().isEmpty()
                    || updated instanceof ZSetVal zset && zset.zset().size() == 0;
            if (empty) {
                removeEntry(shard, key, current);
                return;
            }
            CacheEntry replacement = current.copyWithValue(updated);
            ensureCapacity(shard, key, replacement.estimateBytes());
            shard.put(key, replacement);
            usedMemoryBytes.addAndGet(replacement.estimateBytes() - current.estimateBytes());
        }
    }

    public int expireAt(String key, long expiresAt) {
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry entry = getValidEntry(shard, key, false);
            if (entry == null) return 0;
            if (expiresAt <= System.currentTimeMillis()) removeEntry(shard, key, entry);
            else entry.setExpiresAt(expiresAt);
            return 1;
        }
    }

    public int persist(String key) {
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry entry = getValidEntry(shard, key, false);
            if (entry == null || entry.getExpiresAt() == -1L) return 0;
            entry.setExpiresAt(-1L);
            return 1;
        }
    }

    public long ttl(String key, boolean milliseconds) {
        CacheEntry entry = getValidEntry(shardFor(key), key, true);
        if (entry == null) return -2;
        if (entry.getExpiresAt() == -1L) return -1;
        long remaining = Math.max(0, entry.getExpiresAt() - System.currentTimeMillis());
        return milliseconds ? remaining : remaining / 1000;
    }

    public long getExpireAt(String key) {
        CacheEntry entry = getValidEntry(shardFor(key), key, false);
        return entry == null ? -2L : entry.getExpiresAt();
    }

    public long dbSize() {
        long size = 0;
        for (ConcurrentHashMap<String, CacheEntry> shard : shards) {
            for (String key : shard.keySet()) if (getValidEntry(shard, key, false) != null) size++;
        }
        return size;
    }

    public long getUsedMemoryBytes() { return usedMemoryBytes.get(); }
    public long getMaxMemoryBytes() { return maxMemoryBytes; }
    public EvictionPolicy getEvictionPolicy() { return evictionPolicy; }
    public void setEvictionListener(Consumer<String> listener) {
        evictionListener = java.util.Objects.requireNonNull(listener);
    }
    public int getShardCount() { return shards.length; }
    public long getTotalCommands() { return totalCommands.get(); }

    public List<EntrySnapshot> snapshotEntries() {
        List<EntrySnapshot> snapshots = new ArrayList<>();
        for (ConcurrentHashMap<String, CacheEntry> shard : shards) {
            for (String key : shard.keySet()) {
                synchronized (shard) {
                    CacheEntry entry = getValidEntry(shard, key, false);
                    if (entry != null) snapshots.add(new EntrySnapshot(key, copyValue(entry.getValue()), entry.getExpiresAt()));
                }
            }
        }
        return snapshots;
    }

    public void restore(String key, CacheValue value, long expiresAt) {
        if (expiresAt != -1L && expiresAt <= System.currentTimeMillis()) return;
        ConcurrentHashMap<String, CacheEntry> shard = shardFor(key);
        synchronized (shard) {
            CacheEntry entry = new CacheEntry(copyValue(value), expiresAt);
            ensureCapacity(shard, key, entry.estimateBytes());
            CacheEntry previous = shard.put(key, entry);
            usedMemoryBytes.addAndGet(entry.estimateBytes() - (previous == null ? 0 : previous.estimateBytes()));
        }
    }

    public void flushAll() {
        for (ConcurrentHashMap<String, CacheEntry> shard : shards) {
            synchronized (shard) {
                shard.clear();
            }
        }
        usedMemoryBytes.set(0);
    }

    private void activeExpireSweep() {
        try {
            for (ConcurrentHashMap<String, CacheEntry> shard : shards) {
                boolean repeat;
                do {
                    int sampled = 0;
                    int expired = 0;
                    List<String> keys = new ArrayList<>(shard.keySet());
                    for (int i = 0; i < Math.min(20, keys.size()); i++) {
                        String key = keys.get(ThreadLocalRandom.current().nextInt(keys.size()));
                        synchronized (shard) {
                            CacheEntry entry = shard.get(key);
                            if (entry == null) continue;
                            sampled++;
                            if (entry.isExpired()) {
                                removeEntry(shard, key, entry);
                                expired++;
                            }
                        }
                    }
                    repeat = sampled > 0 && expired * 4 > sampled;
                } while (repeat && !shard.isEmpty());
            }
        } catch (RuntimeException exception) {
            System.err.println("Active expiry sweep failed: " + exception.getMessage());
        }
    }

    @Override
    public void close() {
        expiryExecutor.shutdownNow();
    }

    private static int crc16(byte[] bytes) {
        int crc = 0;
        for (byte b : bytes) {
            crc = ((crc << 8) & 0xFFFF) ^ CRC16_TABLE[((crc >>> 8) ^ (b & 0xFF)) & 0xFF];
        }
        return crc & 0xFFFF;
    }

    private static final int[] CRC16_TABLE = new int[256];
    static {
        for (int i = 0; i < 256; i++) {
            int crc = i << 8;
            for (int j = 0; j < 8; j++) crc = ((crc & 0x8000) != 0) ? (crc << 1) ^ 0x1021 : crc << 1;
            CRC16_TABLE[i] = crc & 0xFFFF;
        }
    }
}
