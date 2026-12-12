package com.dhruv.velocecache.store;

import com.dhruv.velocecache.store.CacheValue.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class ShardedStore implements AutoCloseable {
    public record EntrySnapshot(String key, CacheValue value, long expiresAt) {}

    private static final class Shard {
        final ShardExecutor executor;
        final OffHeapArena arena = new OffHeapArena();
        final Map<String, OffHeapEntry> entries = new HashMap<>();
        final Map<String, Long> keyVersions = new HashMap<>();
        final AtomicLong versionSequence = new AtomicLong();

        Shard(int id) {
            executor = new ShardExecutor(id);
        }
    }

    private final Shard[] shards;
    private final int mask;
    private final AtomicLong totalCommands = new AtomicLong();
    private final AtomicLong commandsProcessed = new AtomicLong();
    private final AtomicLong evictedKeysTotal = new AtomicLong();
    private final AtomicLong usedMemoryBytes = new AtomicLong();
    private final Object memoryLock = new Object();
    private final ReentrantReadWriteLock commandGate = new ReentrantReadWriteLock();
    private final long maxMemoryBytes;
    private final EvictionPolicy evictionPolicy;
    private final ScheduledExecutorService expiryExecutor;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile Consumer<String> evictionListener = ignored -> {};

    public ShardedStore(int requestedShards) {
        this(requestedShards, 0, EvictionPolicy.ALLKEYS_LRU);
    }

    public ShardedStore(int requestedShards, long maxMemoryBytes, EvictionPolicy evictionPolicy) {
        if (requestedShards <= 0) throw new IllegalArgumentException("requestedShards must be greater than zero");
        if (maxMemoryBytes < 0) throw new IllegalArgumentException("maxMemoryBytes cannot be negative");
        int numShards = 1;
        while (numShards < requestedShards) numShards <<= 1;
        shards = new Shard[numShards];
        mask = numShards - 1;
        this.maxMemoryBytes = maxMemoryBytes;
        this.evictionPolicy = java.util.Objects.requireNonNull(evictionPolicy);
        for (int i = 0; i < numShards; i++) shards[i] = new Shard(i);

        expiryExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "veloce-expiry");
            thread.setDaemon(true);
            return thread;
        });
        expiryExecutor.scheduleWithFixedDelay(this::activeExpireSweep, 100, 100, TimeUnit.MILLISECONDS);
    }

    private int shardIndex(String key) {
        return crc16(key.getBytes(StandardCharsets.UTF_8)) & mask;
    }

    private Shard shardFor(String key) {
        totalCommands.incrementAndGet();
        return shards[shardIndex(key)];
    }

    private OffHeapEntry getValidEntry(Shard shard, String key, boolean touch) {
        OffHeapEntry entry = shard.entries.get(key);
        if (entry == null) return null;
        if (entry.isExpired()) {
            removeEntry(shard, key, entry);
            return null;
        }
        if (touch) entry.touch();
        return entry;
    }

    private void removeEntry(Shard shard, String key, OffHeapEntry expected) {
        if (shard.entries.remove(key, expected)) {
            usedMemoryBytes.addAndGet(-expected.estimatedBytes());
            shard.arena.release(expected.pointer());
            markMutated(shard, key);
        }
    }

    private static void markMutated(Shard shard, String key) {
        shard.keyVersions.put(key, shard.versionSequence.incrementAndGet());
    }

    private void putValue(Shard shard, String key, CacheValue value, long expiresAt,
                          OffHeapEntry previous, boolean preserveMetadata) {
        byte[] encoded = encodeValue(value);
        long estimatedBytes = estimateBytes(value);
        putEncodedValue(shard, key, encoded, estimatedBytes, expiresAt, previous, preserveMetadata);
    }

    private void putEncodedValue(Shard shard, String key, byte[] encoded, long estimatedBytes,
                                 long expiresAt, OffHeapEntry previous, boolean preserveMetadata) {
        if (maxMemoryBytes == 0) {
            putValueWithoutCapacityCheck(shard, key, expiresAt, estimatedBytes, encoded, previous, preserveMetadata);
            return;
        }
        synchronized (memoryLock) {
            ensureCapacity(shard, key, estimatedBytes);
            putValueWithoutCapacityCheck(shard, key, expiresAt, estimatedBytes, encoded, previous, preserveMetadata);
        }
    }

    private void putValueWithoutCapacityCheck(Shard shard, String key, long expiresAt, long estimatedBytes,
                                              byte[] encoded, OffHeapEntry previous, boolean preserveMetadata) {
        OffHeapArena.Pointer pointer = shard.arena.allocate(encoded);
        OffHeapEntry replacement = preserveMetadata && previous != null
                ? previous.replaceValue(pointer, expiresAt, estimatedBytes)
                : new OffHeapEntry(pointer, expiresAt, estimatedBytes);
        OffHeapEntry old = shard.entries.put(key, replacement);
        usedMemoryBytes.addAndGet(estimatedBytes - (old == null ? 0 : old.estimatedBytes()));
        if (old != null) shard.arena.release(old.pointer());
        markMutated(shard, key);
    }

    private void ensureCapacity(Shard shard, String key, long newEntryBytes) {
        if (maxMemoryBytes == 0) return;
        OffHeapEntry existing = shard.entries.get(key);
        long existingBytes = existing == null ? 0 : existing.estimatedBytes();
        long required = usedMemoryBytes.get() - existingBytes + newEntryBytes;
        while (required > maxMemoryBytes) {
            if (evictionPolicy == EvictionPolicy.NOEVICTION) throw new OutOfMemoryCommandException();
            String victim = sampleVictim(shard, key);
            if (victim == null) throw new OutOfMemoryCommandException();
            OffHeapEntry removed = shard.entries.get(victim);
            if (removed != null) {
                removeEntry(shard, victim, removed);
                evictedKeysTotal.incrementAndGet();
                evictionListener.accept(victim);
            }
            required = usedMemoryBytes.get() - existingBytes + newEntryBytes;
        }
    }

    private String sampleVictim(Shard shard, String protectedKey) {
        List<String> sampled = new ArrayList<>(8);
        int seen = 0;
        for (String key : new ArrayList<>(shard.entries.keySet())) {
            if (key.equals(protectedKey)) continue;
            OffHeapEntry entry = getValidEntry(shard, key, false);
            if (entry == null) continue;
            if (evictionPolicy == EvictionPolicy.VOLATILE_LRU && entry.expiresAt() == -1L) continue;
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
            OffHeapEntry entry = getValidEntry(shard, key, false);
            if (entry == null) continue;
            if (evictionPolicy == EvictionPolicy.ALLKEYS_LFU) {
                if (entry.lfuFrequency() < lowestFrequency) {
                    lowestFrequency = entry.lfuFrequency();
                    victim = key;
                }
            } else if (entry.idleSeconds() > coldestIdle) {
                coldestIdle = entry.idleSeconds();
                victim = key;
            }
        }
        return victim;
    }

    private CacheValue readValue(Shard shard, OffHeapEntry entry) {
        return decodeValue(shard.arena.read(entry.pointer()));
    }

    private static long estimateBytes(CacheValue value) {
        long base = 64L;
        if (value instanceof StringVal string) return base + string.value().length() * 2L;
        if (value instanceof ListVal list) {
            return base + list.list().stream().mapToLong(item -> item.length() * 2L + 16L).sum();
        }
        if (value instanceof HashVal hash) {
            return base + hash.map().entrySet().stream()
                    .mapToLong(entry -> (entry.getKey().length() + entry.getValue().length()) * 2L + 32L).sum();
        }
        if (value instanceof SetVal set) {
            return base + set.set().stream().mapToLong(item -> item.length() * 2L + 16L).sum();
        }
        if (value instanceof ZSetVal zset) return base + zset.zset().size() * 96L;
        if (value instanceof StreamVal stream) {
            long entryBytes = stream.stream().entries().stream().mapToLong(entry -> {
                long fields = entry.fields().entrySet().stream()
                        .mapToLong(field -> (field.getKey().length() + field.getValue().length()) * 2L + 32L).sum();
                return 32L + entry.id().toString().length() * 2L + fields;
            }).sum();
            return base + entryBytes;
        }
        throw new IllegalArgumentException("Unsupported cache value type: " + value.getClass());
    }

    private <T extends CacheValue> void mutate(
            String key, Class<T> type, Supplier<T> emptyValue, Consumer<T> mutation) {
        Shard shard = shardFor(key);
        shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            CacheValue existing = current == null ? null : readValue(shard, current);
            if (existing != null && !type.isInstance(existing)) throw new WrongTypeException();
            T value = existing == null ? emptyValue.get() : type.cast(existing);
            mutation.accept(value);
            putValue(shard, key, value, current == null ? -1L : current.expiresAt(), current, true);
            return null;
        });
    }

    private <T extends CacheValue> void mutateExisting(
            String key, Class<T> type, Consumer<T> mutation, Predicate<T> empty) {
        Shard shard = shardFor(key);
        shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            if (current == null) return null;
            CacheValue existing = readValue(shard, current);
            if (!type.isInstance(existing)) throw new WrongTypeException();
            T updated = type.cast(existing);
            mutation.accept(updated);
            if (empty.test(updated)) {
                removeEntry(shard, key, current);
            } else {
                putValue(shard, key, updated, current.expiresAt(), current, true);
            }
            return null;
        });
    }

    public void set(String key, String value) {
        set(key, value, -1L, false, false);
    }

    public boolean set(String key, String value, long expiresAt, boolean nx, boolean xx) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry existing = getValidEntry(shard, key, false);
            if (nx && existing != null || xx && existing == null) return false;
            putValue(shard, key, new StringVal(value), expiresAt, existing, false);
            return true;
        });
    }

    public String get(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return null;
            CacheValue value = readValue(shard, entry);
            if (value instanceof StringVal string) return string.value();
            throw new WrongTypeException();
        });
    }

    public int del(String... keys) {
        Map<Integer, List<String>> grouped = new LinkedHashMap<>();
        for (String key : keys) {
            totalCommands.incrementAndGet();
            grouped.computeIfAbsent(shardIndex(key), ignored -> new ArrayList<>()).add(key);
        }
        return runGrouped(grouped, (shard, shardKeys) -> {
            int count = 0;
            for (String key : shardKeys) {
                OffHeapEntry entry = getValidEntry(shard, key, false);
                if (entry != null) {
                    removeEntry(shard, key, entry);
                    count++;
                }
            }
            return count;
        });
    }

    public int exists(String... keys) {
        Map<Integer, List<String>> grouped = new LinkedHashMap<>();
        for (String key : keys) {
            totalCommands.incrementAndGet();
            grouped.computeIfAbsent(shardIndex(key), ignored -> new ArrayList<>()).add(key);
        }
        return runGrouped(grouped, (shard, shardKeys) -> {
            int count = 0;
            for (String key : shardKeys) if (getValidEntry(shard, key, true) != null) count++;
            return count;
        });
    }

    private int runGrouped(Map<Integer, List<String>> grouped, GroupOperation operation) {
        List<CompletableFuture<Integer>> futures = new ArrayList<>();
        grouped.forEach((index, keys) -> {
            Shard shard = shards[index];
            futures.add(shard.executor.submit(() -> operation.apply(shard, keys)));
        });
        int total = 0;
        for (CompletableFuture<Integer> future : futures) total += await(future);
        return total;
    }

    @FunctionalInterface
    private interface GroupOperation {
        int apply(Shard shard, List<String> keys);
    }

    public Map<String, String> mget(List<String> keys) {
        Map<Integer, List<String>> grouped = new LinkedHashMap<>();
        for (String key : keys) {
            totalCommands.incrementAndGet();
            grouped.computeIfAbsent(shardIndex(key), ignored -> new ArrayList<>()).add(key);
        }
        List<CompletableFuture<Map<String, String>>> futures = new ArrayList<>();
        grouped.forEach((index, shardKeys) -> {
            Shard shard = shards[index];
            futures.add(shard.executor.submit(() -> {
                Map<String, String> values = new HashMap<>();
                for (String key : shardKeys) {
                    OffHeapEntry entry = getValidEntry(shard, key, true);
                    if (entry == null) {
                        values.put(key, null);
                        continue;
                    }
                    CacheValue value = readValue(shard, entry);
                    if (!(value instanceof StringVal string)) throw new WrongTypeException();
                    values.put(key, string.value());
                }
                return values;
            }));
        });
        Map<String, String> result = new HashMap<>();
        for (CompletableFuture<Map<String, String>> future : futures) result.putAll(await(future));
        return result;
    }

    public void mset(Map<String, String> values) {
        Map<Integer, Map<String, String>> grouped = new LinkedHashMap<>();
        values.forEach((key, value) -> {
            totalCommands.incrementAndGet();
            grouped.computeIfAbsent(shardIndex(key), ignored -> new LinkedHashMap<>()).put(key, value);
        });
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        grouped.forEach((index, shardValues) -> {
            Shard shard = shards[index];
            futures.add(shard.executor.submit(() -> {
                shardValues.forEach((key, value) -> putValue(shard, key, new StringVal(value), -1L, null, false));
                return null;
            }));
        });
        for (CompletableFuture<Void> future : futures) await(future);
    }

    public long incrBy(String key, long delta) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            CacheValue existing = current == null ? null : readValue(shard, current);
            if (existing != null && !(existing instanceof StringVal)) throw new WrongTypeException();
            long oldValue = existing == null ? 0 : Long.parseLong(((StringVal) existing).value());
            long nextValue = Math.addExact(oldValue, delta);
            putValue(shard, key, new StringVal(Long.toString(nextValue)),
                    current == null ? -1L : current.expiresAt(), current, true);
            return nextValue;
        });
    }

    public int push(String key, boolean left, List<String> values) {
        if (left) return pushLeft(key, values);
        return pushRight(key, values);
    }

    private int pushRight(String key, List<String> values) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            if (current != null && shard.arena.readByte(current.pointer(), 0) == 8) {
                int oldCount = shard.arena.readInt(current.pointer(), 1);
                int newCount = Math.addExact(oldCount, values.size());
                byte[] suffix = encodeListSuffix(values);
                long estimate = Math.addExact(current.estimatedBytes(), estimateListItems(values));
                if (maxMemoryBytes == 0) {
                    appendListWithoutCapacityCheck(shard, key, current, suffix, newCount, estimate);
                } else synchronized (memoryLock) {
                    ensureCapacity(shard, key, estimate);
                    appendListWithoutCapacityCheck(shard, key, current, suffix, newCount, estimate);
                }
                return newCount;
            }

            CacheValue existing = current == null ? null : readValue(shard, current);
            if (existing != null && !(existing instanceof ListVal)) throw new WrongTypeException();
            Deque<String> list = existing == null
                    ? new ArrayDeque<>() : new ArrayDeque<>(((ListVal) existing).list());
            for (String item : values) list.addLast(item);
            ListVal listValue = new ListVal(list);
            putEncodedValue(shard, key, encodeList(list, 8, false), estimateBytes(listValue),
                    current == null ? -1L : current.expiresAt(), current, true);
            return list.size();
        });
    }

    private int pushLeft(String key, List<String> values) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            if (current != null && shard.arena.readByte(current.pointer(), 0) == 7) {
                int oldCount = shard.arena.readInt(current.pointer(), 1);
                int newCount = Math.addExact(oldCount, values.size());
                byte[] suffix = encodeListSuffix(values);
                long estimate = Math.addExact(current.estimatedBytes(), estimateListItems(values));
                if (maxMemoryBytes == 0) {
                    appendListWithoutCapacityCheck(shard, key, current, suffix, newCount, estimate);
                } else synchronized (memoryLock) {
                    ensureCapacity(shard, key, estimate);
                    appendListWithoutCapacityCheck(shard, key, current, suffix, newCount, estimate);
                }
                return newCount;
            }

            CacheValue existing = current == null ? null : readValue(shard, current);
            if (existing != null && !(existing instanceof ListVal)) throw new WrongTypeException();
            Deque<String> list = existing == null
                    ? new ArrayDeque<>() : new ArrayDeque<>(((ListVal) existing).list());
            for (String item : values) list.addFirst(item);
            putValue(shard, key, new ListVal(list), current == null ? -1L : current.expiresAt(), current, true);
            return list.size();
        });
    }

    private void appendListWithoutCapacityCheck(Shard shard, String key, OffHeapEntry current,
                                                byte[] suffix, int newCount, long estimate) {
        OffHeapArena.Pointer pointer = shard.arena.append(current.pointer(), suffix);
        shard.arena.writeInt(pointer, 1, newCount);
        shard.entries.put(key, current.replaceValue(pointer, current.expiresAt(), estimate));
        usedMemoryBytes.addAndGet(estimate - current.estimatedBytes());
        markMutated(shard, key);
    }

    private static long estimateListItems(List<String> values) {
        long estimate = 0;
        for (String value : values) {
            estimate = Math.addExact(estimate, Math.addExact(16L, value.length() * 2L));
        }
        return estimate;
    }

    private static byte[] encodeListSuffix(List<String> values) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            for (String value : values) writeString(output, value);
            output.flush();
            return bytes.toByteArray();
        } catch (IOException exception) {
            throw new UncheckedIOException("Unable to encode list values", exception);
        }
    }

    public String pop(String key, boolean left) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            if (current == null) return null;
            CacheValue value = readValue(shard, current);
            if (!(value instanceof ListVal listValue)) throw new WrongTypeException();
            Deque<String> list = new ArrayDeque<>(listValue.list());
            String result = left ? list.pollFirst() : list.pollLast();
            if (list.isEmpty()) removeEntry(shard, key, current);
            else putValue(shard, key, new ListVal(list), current.expiresAt(), current, true);
            return result;
        });
    }

    public List<String> lrange(String key, int start, int stop) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return List.of();
            CacheValue value = readValue(shard, entry);
            if (!(value instanceof ListVal list)) throw new WrongTypeException();
            List<String> items = new ArrayList<>(list.list());
            int size = items.size();
            int normalizedStart = start < 0 ? Math.max(0, size + start) : start;
            int normalizedStop = stop < 0 ? size + stop : stop;
            if (normalizedStart > normalizedStop || normalizedStart >= size) return List.of();
            return new ArrayList<>(items.subList(normalizedStart, Math.min(normalizedStop, size - 1) + 1));
        });
    }

    public int llen(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return 0;
            CacheValue value = readValue(shard, entry);
            if (value instanceof ListVal list) return list.list().size();
            throw new WrongTypeException();
        });
    }

    public int hset(String key, Map<String, String> fields) {
        int[] added = new int[1];
        mutate(key, HashVal.class, () -> new HashVal(new HashMap<>()), hash -> {
            for (var entry : fields.entrySet()) {
                if (hash.map().put(entry.getKey(), entry.getValue()) == null) added[0]++;
            }
        });
        return added[0];
    }

    public String hget(String key, String field) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return null;
            CacheValue value = readValue(shard, entry);
            if (value instanceof HashVal hash) return hash.map().get(field);
            throw new WrongTypeException();
        });
    }

    public int hdel(String key, List<String> fields) {
        int[] removed = new int[1];
        mutateExisting(key, HashVal.class, hash -> {
            for (String field : fields) if (hash.map().remove(field) != null) removed[0]++;
        }, hash -> hash.map().isEmpty());
        return removed[0];
    }

    public List<String> hgetall(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return List.of();
            CacheValue value = readValue(shard, entry);
            if (!(value instanceof HashVal hash)) throw new WrongTypeException();
            List<String> flat = new ArrayList<>(hash.map().size() * 2);
            hash.map().forEach((field, fieldValue) -> { flat.add(field); flat.add(fieldValue); });
            return flat;
        });
    }

    public int sadd(String key, List<String> members) {
        int[] added = new int[1];
        mutate(key, SetVal.class, () -> new SetVal(new HashSet<>()), set -> {
            for (String member : members) if (set.set().add(member)) added[0]++;
        });
        return added[0];
    }

    public int srem(String key, List<String> members) {
        int[] removed = new int[1];
        mutateExisting(key, SetVal.class, set -> {
            for (String member : members) if (set.set().remove(member)) removed[0]++;
        }, set -> set.set().isEmpty());
        return removed[0];
    }

    public List<String> smembers(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return List.of();
            CacheValue value = readValue(shard, entry);
            if (value instanceof SetVal set) return new ArrayList<>(set.set());
            throw new WrongTypeException();
        });
    }

    public int sismember(String key, String member) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return 0;
            CacheValue value = readValue(shard, entry);
            if (value instanceof SetVal set) return set.set().contains(member) ? 1 : 0;
            throw new WrongTypeException();
        });
    }

    public int zadd(String key, Map<String, Double> entries) {
        int[] added = new int[1];
        mutate(key, ZSetVal.class, () -> new ZSetVal(new SkipListZSet()), zset ->
                entries.forEach((member, score) -> added[0] += zset.zset().add(member, score)));
        return added[0];
    }

    public List<String> zrange(String key, int start, int stop, boolean withScores) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return List.of();
            CacheValue value = readValue(shard, entry);
            if (value instanceof ZSetVal zset) return zset.zset().range(start, stop, withScores);
            throw new WrongTypeException();
        });
    }

    public String zscore(String key, String member) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return null;
            CacheValue value = readValue(shard, entry);
            if (!(value instanceof ZSetVal zset)) throw new WrongTypeException();
            Double score = zset.zset().score(member);
            if (score == null) return null;
            return score == Math.floor(score) && !Double.isInfinite(score)
                    ? Long.toString((long) score.doubleValue()) : Double.toString(score);
        });
    }

    public Long zrank(String key, String member) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return null;
            CacheValue value = readValue(shard, entry);
            if (value instanceof ZSetVal zset) return zset.zset().rank(member);
            throw new WrongTypeException();
        });
    }

    public int zrem(String key, List<String> members) {
        int[] removed = new int[1];
        mutateExisting(key, ZSetVal.class,
                zset -> members.forEach(member -> removed[0] += zset.zset().remove(member)),
                zset -> zset.zset().size() == 0);
        return removed[0];
    }

    public String xadd(String key, String requestedId, Map<String, String> fields) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry current = getValidEntry(shard, key, true);
            EventStream stream;
            if (current == null) {
                stream = new EventStream();
            } else {
                CacheValue value = readValue(shard, current);
                if (!(value instanceof StreamVal streamValue)) throw new WrongTypeException();
                stream = streamValue.stream();
            }
            String id = stream.add(requestedId, fields);
            putValue(shard, key, new StreamVal(stream), current == null ? -1L : current.expiresAt(),
                    current, true);
            return id;
        });
    }

    public int xlen(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return 0;
            CacheValue value = readValue(shard, entry);
            if (value instanceof StreamVal stream) return stream.stream().size();
            throw new WrongTypeException();
        });
    }

    public List<EventStream.Entry> xrange(String key, StreamId start, StreamId end, int count) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return List.of();
            CacheValue value = readValue(shard, entry);
            if (value instanceof StreamVal stream) return stream.stream().range(start, end, count);
            throw new WrongTypeException();
        });
    }

    public List<EventStream.Entry> xread(String key, StreamId after, int count) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return List.of();
            CacheValue value = readValue(shard, entry);
            if (value instanceof StreamVal stream) return stream.stream().readAfter(after, count);
            throw new WrongTypeException();
        });
    }

    public int expireAt(String key, long expiresAt) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, false);
            if (entry == null) return 0;
            if (expiresAt <= System.currentTimeMillis()) removeEntry(shard, key, entry);
            else {
                entry.setExpiresAt(expiresAt);
                markMutated(shard, key);
            }
            return 1;
        });
    }

    public int persist(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, false);
            if (entry == null || entry.expiresAt() == -1L) return 0;
            entry.setExpiresAt(-1L);
            markMutated(shard, key);
            return 1;
        });
    }

    public long keyVersion(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            getValidEntry(shard, key, false);
            return shard.keyVersions.getOrDefault(key, 0L);
        });
    }

    public <T> T withCommandLock(Supplier<T> command) {
        var lock = commandGate.readLock();
        lock.lock();
        try {
            return command.get();
        } finally {
            lock.unlock();
        }
    }

    public <T> T executeAtomically(Supplier<T> transaction) {
        var lock = commandGate.writeLock();
        lock.lock();
        try {
            return transaction.get();
        } finally {
            lock.unlock();
        }
    }

    public long ttl(String key, boolean milliseconds) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, true);
            if (entry == null) return -2L;
            if (entry.expiresAt() == -1L) return -1L;
            long remaining = Math.max(0, entry.expiresAt() - System.currentTimeMillis());
            return milliseconds ? remaining : remaining / 1000;
        });
    }

    public long getExpireAt(String key) {
        Shard shard = shardFor(key);
        return shard.executor.call(() -> {
            OffHeapEntry entry = getValidEntry(shard, key, false);
            return entry == null ? -2L : entry.expiresAt();
        });
    }

    public long dbSize() {
        List<CompletableFuture<Long>> futures = new ArrayList<>();
        for (Shard shard : shards) futures.add(shard.executor.submit(() -> {
            long count = 0;
            for (String key : new ArrayList<>(shard.entries.keySet())) {
                if (getValidEntry(shard, key, false) != null) count++;
            }
            return count;
        }));
        long size = 0;
        for (CompletableFuture<Long> future : futures) size += await(future);
        return size;
    }

    public long getUsedMemoryBytes() { return usedMemoryBytes.get(); }
    public long getMaxMemoryBytes() { return maxMemoryBytes; }
    public EvictionPolicy getEvictionPolicy() { return evictionPolicy; }
    public long getCommandsProcessed() { return commandsProcessed.get(); }
    public long getEvictedKeysTotal() { return evictedKeysTotal.get(); }
    public void recordCommandProcessed() { commandsProcessed.incrementAndGet(); }
    public long getKeyCount() { return dbSize(); }
    public void setEvictionListener(Consumer<String> listener) {
        evictionListener = java.util.Objects.requireNonNull(listener);
    }
    public int getShardCount() { return shards.length; }
    public long getTotalCommands() { return totalCommands.get(); }

    public List<EntrySnapshot> snapshotEntries() {
        List<CompletableFuture<List<EntrySnapshot>>> futures = new ArrayList<>();
        for (Shard shard : shards) futures.add(shard.executor.submit(() -> {
            List<EntrySnapshot> snapshots = new ArrayList<>();
            for (String key : new ArrayList<>(shard.entries.keySet())) {
                OffHeapEntry entry = getValidEntry(shard, key, false);
                if (entry != null) snapshots.add(new EntrySnapshot(key, readValue(shard, entry), entry.expiresAt()));
            }
            return snapshots;
        }));
        List<EntrySnapshot> all = new ArrayList<>();
        for (CompletableFuture<List<EntrySnapshot>> future : futures) all.addAll(await(future));
        return all;
    }

    public void restore(String key, CacheValue value, long expiresAt) {
        if (expiresAt != -1L && expiresAt <= System.currentTimeMillis()) return;
        Shard shard = shardFor(key);
        shard.executor.call(() -> {
            OffHeapEntry previous = getValidEntry(shard, key, false);
            putValue(shard, key, value, expiresAt, previous, false);
            return null;
        });
    }

    public void flushAll() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (Shard shard : shards) futures.add(shard.executor.submit(() -> {
            for (Map.Entry<String, OffHeapEntry> entry : new ArrayList<>(shard.entries.entrySet())) {
                removeEntry(shard, entry.getKey(), entry.getValue());
            }
            return null;
        }));
        for (CompletableFuture<Void> future : futures) await(future);
    }

    private void activeExpireSweep() {
        if (closed.get()) return;
        var lock = commandGate.readLock();
        lock.lock();
        try {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (Shard shard : shards) futures.add(shard.executor.submit(() -> {
                boolean repeat;
                do {
                    List<String> keys = new ArrayList<>(shard.entries.keySet());
                    if (keys.isEmpty()) return null;
                    int sampled = 0;
                    int expired = 0;
                    int count = Math.min(20, keys.size());
                    for (int i = 0; i < count; i++) {
                        int selected = i + ThreadLocalRandom.current().nextInt(keys.size() - i);
                        String sampledKey = keys.get(selected);
                        keys.set(selected, keys.get(i));
                        keys.set(i, sampledKey);
                        OffHeapEntry entry = shard.entries.get(sampledKey);
                        if (entry == null) continue;
                        sampled++;
                        if (entry.isExpired()) {
                            removeEntry(shard, sampledKey, entry);
                            expired++;
                        }
                    }
                    repeat = sampled > 0 && expired * 4 > sampled;
                } while (repeat && !shard.entries.isEmpty());
                return null;
            }));
            for (CompletableFuture<Void> future : futures) {
                try {
                    await(future);
                } catch (RuntimeException failure) {
                    if (!closed.get()) System.err.println("Active expiry sweep failed: " + failure.getMessage());
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private static <T> T await(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException exception) {
            Throwable cause = exception.getCause();
            if (cause instanceof RuntimeException runtimeException) throw runtimeException;
            if (cause instanceof Error error) throw error;
            throw exception;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        expiryExecutor.shutdownNow();
        try {
            expiryExecutor.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
        for (Shard shard : shards) {
            shard.executor.call(() -> {
                shard.arena.close();
                return null;
            });
            shard.executor.close();
        }
    }

    private static byte[] encodeValue(CacheValue value) {
        if (value instanceof ListVal list) return encodeList(list.list(), 7, true);
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            if (value instanceof StringVal string) {
                output.writeByte(1);
                writeString(output, string.value());
            } else if (value instanceof HashVal hash) {
                output.writeByte(3);
                output.writeInt(hash.map().size());
                for (Map.Entry<String, String> entry : hash.map().entrySet()) {
                    writeString(output, entry.getKey());
                    writeString(output, entry.getValue());
                }
            } else if (value instanceof SetVal set) {
                output.writeByte(4);
                output.writeInt(set.set().size());
                for (String item : set.set()) writeString(output, item);
            } else if (value instanceof ZSetVal zset) {
                output.writeByte(5);
                int size = zset.zset().size();
                output.writeInt(size);
                List<String> pairs = zset.zset().range(0, size - 1, true);
                for (int i = 0; i < pairs.size(); i += 2) {
                    writeString(output, pairs.get(i));
                    output.writeDouble(Double.parseDouble(pairs.get(i + 1)));
                }
            } else if (value instanceof StreamVal stream) {
                output.writeByte(6);
                List<EventStream.Entry> entries = stream.stream().entries();
                output.writeInt(entries.size());
                for (EventStream.Entry entry : entries) {
                    writeString(output, entry.id().toString());
                    output.writeInt(entry.fields().size());
                    for (Map.Entry<String, String> field : entry.fields().entrySet()) {
                        writeString(output, field.getKey());
                        writeString(output, field.getValue());
                    }
                }
            } else {
                throw new IllegalArgumentException("Unsupported cache value type: " + value.getClass());
            }
            output.flush();
            return bytes.toByteArray();
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to encode cache value", exception);
        }
    }

    private static byte[] encodeList(Deque<String> list, int tag, boolean reverse) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            output.writeByte(tag);
            output.writeInt(list.size());
            var iterator = reverse ? list.descendingIterator() : list.iterator();
            while (iterator.hasNext()) writeString(output, iterator.next());
            output.flush();
            return bytes.toByteArray();
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to encode cache list", exception);
        }
    }

    private static CacheValue decodeValue(byte[] bytes) {
        try {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes));
            CacheValue result = switch (input.readUnsignedByte()) {
                case 1 -> new StringVal(readString(input));
                case 2 -> {
                    int count = readCount(input);
                    Deque<String> list = new ArrayDeque<>();
                    for (int i = 0; i < count; i++) list.addLast(readString(input));
                    yield new ListVal(list);
                }
                case 7 -> {
                    int count = readCount(input);
                    Deque<String> list = new ArrayDeque<>();
                    for (int i = 0; i < count; i++) list.addFirst(readString(input));
                    yield new ListVal(list);
                }
                case 8 -> {
                    int count = readCount(input);
                    Deque<String> list = new ArrayDeque<>();
                    for (int i = 0; i < count; i++) list.addLast(readString(input));
                    yield new ListVal(list);
                }
                case 3 -> {
                    int count = readCount(input);
                    Map<String, String> hash = new HashMap<>();
                    for (int i = 0; i < count; i++) hash.put(readString(input), readString(input));
                    yield new HashVal(hash);
                }
                case 4 -> {
                    int count = readCount(input);
                    Set<String> set = new HashSet<>();
                    for (int i = 0; i < count; i++) set.add(readString(input));
                    yield new SetVal(set);
                }
                case 5 -> {
                    int count = readCount(input);
                    SkipListZSet zset = new SkipListZSet();
                    for (int i = 0; i < count; i++) zset.add(readString(input), input.readDouble());
                    yield new ZSetVal(zset);
                }
                case 6 -> {
                    int count = readCount(input);
                    EventStream stream = new EventStream();
                    for (int i = 0; i < count; i++) {
                        String id = readString(input);
                        int fieldCount = readCount(input);
                        Map<String, String> fields = new LinkedHashMap<>();
                        for (int j = 0; j < fieldCount; j++) {
                            fields.put(readString(input), readString(input));
                        }
                        stream.add(id, fields);
                    }
                    yield new StreamVal(stream);
                }
                default -> throw new IllegalArgumentException("Unknown off-heap cache value type");
            };
            if (input.available() != 0) throw new IllegalArgumentException("Trailing bytes in off-heap cache value");
            return result;
        } catch (IOException exception) {
            throw new IllegalArgumentException("Invalid off-heap cache value", exception);
        }
    }

    private static int readCount(DataInputStream input) throws IOException {
        int count = input.readInt();
        if (count < 0) throw new IllegalArgumentException("Negative off-heap collection length");
        return count;
    }

    private static void writeString(DataOutputStream output, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        output.writeInt(encoded.length);
        output.write(encoded);
    }

    private static String readString(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length < 0 || length > input.available()) throw new IllegalArgumentException("Invalid string length");
        return new String(input.readNBytes(length), StandardCharsets.UTF_8);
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
