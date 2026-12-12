package com.dhruv.velocecache.persistence;

import com.dhruv.velocecache.store.CacheValue;
import com.dhruv.velocecache.store.EventStream;
import com.dhruv.velocecache.store.ShardedStore;
import com.dhruv.velocecache.store.SkipListZSet;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.zip.CRC32;

public final class RdbSnapshotter implements AutoCloseable {
    private static final byte[] MAGIC = "VELOCE01".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    private static final int MAX_ELEMENTS = 10_000_000;

    private final Path path;
    private final Path temporaryPath;
    private final ExecutorService background = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "veloce-rdb-writer");
        thread.setDaemon(true);
        return thread;
    });
    private final AtomicLong lastSave = new AtomicLong();

    public RdbSnapshotter(Path path) {
        this.path = path.toAbsolutePath();
        temporaryPath = this.path.resolveSibling(this.path.getFileName() + ".tmp");
        if (Files.exists(this.path)) {
            try {
                lastSave.set(Files.getLastModifiedTime(this.path).toMillis() / 1000L);
            } catch (IOException exception) {
                throw new IllegalStateException("Unable to read RDB snapshot timestamp", exception);
            }
        }
    }

    public synchronized void save(ShardedStore store) throws IOException {
        saveSnapshot(store.snapshotEntries());
    }

    private synchronized void saveSnapshot(List<ShardedStore.EntrySnapshot> entries) throws IOException {
        Files.createDirectories(path.getParent());
        byte[] snapshot = encodeSnapshot(entries);
        try (FileChannel output = FileChannel.open(temporaryPath, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer data = ByteBuffer.wrap(snapshot);
            while (data.hasRemaining()) output.write(data);
            output.force(true);
        }
        try {
            Files.move(temporaryPath, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException exception) {
            Files.move(temporaryPath, path, StandardCopyOption.REPLACE_EXISTING);
        }
        lastSave.set(System.currentTimeMillis() / 1000L);
    }

    public byte[] snapshotBytes(ShardedStore store) throws IOException {
        return encodeSnapshot(store.snapshotEntries());
    }

    private static byte[] encodeSnapshot(List<ShardedStore.EntrySnapshot> entries) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(payload)) {
            output.write(MAGIC);
            output.writeInt(entries.size());
            for (ShardedStore.EntrySnapshot entry : entries) writeEntry(output, entry);
        }
        byte[] content = payload.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(content);
        ByteArrayOutputStream completeSnapshot = new ByteArrayOutputStream(content.length + Integer.BYTES);
        completeSnapshot.write(content);
        try (DataOutputStream output = new DataOutputStream(completeSnapshot)) {
            output.writeInt((int) crc.getValue());
            output.flush();
        }
        return completeSnapshot.toByteArray();
    }

    public CompletableFuture<Void> saveAsync(ShardedStore store) {
        return saveAsync(store::snapshotEntries);
    }

    public CompletableFuture<Void> saveAsync(List<ShardedStore.EntrySnapshot> entries) {
        List<ShardedStore.EntrySnapshot> snapshot = List.copyOf(entries);
        return saveAsync(() -> snapshot);
    }

    public CompletableFuture<Void> saveAsync(Supplier<List<ShardedStore.EntrySnapshot>> snapshotSupplier) {
        return CompletableFuture.runAsync(() -> {
            try {
                saveSnapshot(snapshotSupplier.get());
            } catch (IOException exception) {
                throw new java.util.concurrent.CompletionException(exception);
            }
        }, background);
    }

    public boolean load(ShardedStore store) throws IOException {
        if (!Files.exists(path)) return false;
        byte[] contents = Files.readAllBytes(path);
        List<ShardedStore.EntrySnapshot> entries = decodeSnapshot(contents);
        for (ShardedStore.EntrySnapshot entry : entries) {
            store.restore(entry.key(), entry.value(), entry.expiresAt());
        }
        lastSave.set(Files.getLastModifiedTime(path).toMillis() / 1000L);
        return true;
    }

    public void loadBytes(byte[] contents, ShardedStore store) throws IOException {
        List<ShardedStore.EntrySnapshot> entries = decodeSnapshot(contents);
        store.flushAll();
        for (ShardedStore.EntrySnapshot entry : entries) {
            store.restore(entry.key(), entry.value(), entry.expiresAt());
        }
        lastSave.set(System.currentTimeMillis() / 1000L);
    }

    private static List<ShardedStore.EntrySnapshot> decodeSnapshot(byte[] contents) throws IOException {
        if (contents.length < MAGIC.length + Integer.BYTES * 2) throw new IOException("RDB snapshot is truncated");
        int dataLength = contents.length - Integer.BYTES;
        int expected = new DataInputStream(new ByteArrayInputStream(contents, dataLength, Integer.BYTES)).readInt();
        CRC32 crc = new CRC32();
        crc.update(contents, 0, dataLength);
        if ((int) crc.getValue() != expected) throw new IOException("RDB checksum mismatch");

        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(contents, 0, dataLength))) {
            byte[] magic = input.readNBytes(MAGIC.length);
            if (!java.util.Arrays.equals(MAGIC, magic)) throw new IOException("Invalid RDB snapshot header");
            int count = input.readInt();
            if (count < 0 || count > MAX_ELEMENTS) throw new IOException("Invalid RDB entry count: " + count);
            List<ShardedStore.EntrySnapshot> entries = new ArrayList<>(count);
            for (int i = 0; i < count; i++) entries.add(readEntry(input));
            if (input.available() != 0) throw new IOException("Unexpected trailing data in RDB snapshot");
            return entries;
        } catch (RuntimeException exception) {
            throw new IOException("Invalid RDB snapshot content", exception);
        }
    }

    public long lastSave() {
        return lastSave.get();
    }

    private static void writeEntry(DataOutputStream output, ShardedStore.EntrySnapshot entry) throws IOException {
        writeText(output, entry.key());
        output.writeLong(entry.expiresAt());
        CacheValue value = entry.value();
        switch (value) {
            case CacheValue.StringVal string -> {
                output.writeByte(1);
                writeText(output, string.value());
            }
            case CacheValue.ListVal list -> {
                output.writeByte(2);
                output.writeInt(list.list().size());
                for (String item : list.list()) writeText(output, item);
            }
            case CacheValue.HashVal hash -> {
                output.writeByte(3);
                output.writeInt(hash.map().size());
                for (var field : hash.map().entrySet()) {
                    writeText(output, field.getKey());
                    writeText(output, field.getValue());
                }
            }
            case CacheValue.SetVal set -> {
                output.writeByte(4);
                output.writeInt(set.set().size());
                for (String item : set.set()) writeText(output, item);
            }
            case CacheValue.ZSetVal zset -> {
                output.writeByte(5);
                List<String> entries = zset.zset().range(0, -1, true);
                output.writeInt(zset.zset().size());
                for (int i = 0; i < entries.size(); i += 2) {
                    writeText(output, entries.get(i));
                    writeText(output, entries.get(i + 1));
                }
            }
            case CacheValue.StreamVal stream -> {
                output.writeByte(6);
                List<EventStream.Entry> entries = stream.stream().entries();
                output.writeInt(entries.size());
                for (EventStream.Entry event : entries) {
                    writeText(output, event.id().toString());
                    output.writeInt(event.fields().size());
                    for (var field : event.fields().entrySet()) {
                        writeText(output, field.getKey());
                        writeText(output, field.getValue());
                    }
                }
            }
        }
    }

    private static ShardedStore.EntrySnapshot readEntry(DataInputStream input) throws IOException {
        String key = readText(input);
        long expiresAt = input.readLong();
        int type = input.readUnsignedByte();
        CacheValue value = switch (type) {
            case 1 -> new CacheValue.StringVal(readText(input));
            case 2 -> {
                int count = readCount(input);
                ArrayDeque<String> list = new ArrayDeque<>(count);
                for (int i = 0; i < count; i++) list.addLast(readText(input));
                yield new CacheValue.ListVal(list);
            }
            case 3 -> {
                int count = readCount(input);
                Map<String, String> fields = new HashMap<>();
                for (int i = 0; i < count; i++) fields.put(readText(input), readText(input));
                yield new CacheValue.HashVal(fields);
            }
            case 4 -> {
                int count = readCount(input);
                Set<String> members = new HashSet<>();
                for (int i = 0; i < count; i++) members.add(readText(input));
                yield new CacheValue.SetVal(members);
            }
            case 5 -> {
                int count = readCount(input);
                SkipListZSet zset = new SkipListZSet();
                for (int i = 0; i < count; i++) {
                    String member = readText(input);
                    double score;
                    try {
                        score = Double.parseDouble(readText(input));
                    } catch (NumberFormatException exception) {
                        throw new IOException("Invalid ZSET score", exception);
                    }
                    zset.add(member, score);
                }
                yield new CacheValue.ZSetVal(zset);
            }
            case 6 -> {
                int count = readCount(input);
                EventStream stream = new EventStream();
                for (int i = 0; i < count; i++) {
                    String id = readText(input);
                    int fieldCount = readCount(input);
                    Map<String, String> fields = new java.util.LinkedHashMap<>();
                    for (int j = 0; j < fieldCount; j++) fields.put(readText(input), readText(input));
                    stream.add(id, fields);
                }
                yield new CacheValue.StreamVal(stream);
            }
            default -> throw new IOException("Unknown RDB value type: " + type);
        };
        return new ShardedStore.EntrySnapshot(key, value, expiresAt);
    }

    private static int readCount(DataInputStream input) throws IOException {
        int count = input.readInt();
        if (count < 0 || count > MAX_ELEMENTS) throw new IOException("Invalid RDB collection size: " + count);
        return count;
    }

    private static void writeText(DataOutputStream output, String value) throws IOException {
        byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        output.writeInt(bytes.length);
        output.write(bytes);
    }

    private static String readText(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length < 0 || length > 64 * 1024 * 1024) throw new IOException("Invalid RDB string length: " + length);
        byte[] bytes = input.readNBytes(length);
        if (bytes.length != length) throw new IOException("Truncated RDB string");
        return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        background.shutdown();
        try {
            if (!background.awaitTermination(30, TimeUnit.SECONDS)) background.shutdownNow();
        } catch (InterruptedException exception) {
            background.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
