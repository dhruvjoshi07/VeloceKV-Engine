package com.dhruv.velocecache.persistence;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

public final class AofLogger implements AutoCloseable {
    private sealed interface Task permits CommandTask, RewriteTask, StopTask {}
    private record CommandTask(List<List<String>> commands) implements Task {}
    private record RewriteTask(Supplier<List<List<String>>> snapshot, CompletableFuture<Void> completion) implements Task {}
    private record StopTask() implements Task {}

    private final Path path;
    private final Path temporaryPath;
    private final BlockingQueue<Task> queue = new LinkedBlockingQueue<>();
    private final Object enqueueLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Thread writer;
    private volatile IOException failure;
    private volatile FileChannel channel;

    public AofLogger(Path path) throws IOException {
        this.path = path.toAbsolutePath();
        this.temporaryPath = this.path.resolveSibling(this.path.getFileName() + ".tmp");
        Files.createDirectories(this.path.getParent());
        channel = openChannel(this.path);
        writer = new Thread(this::runWriter, "veloce-aof-writer");
        writer.setDaemon(true);
        writer.start();
    }

    private static FileChannel openChannel(Path file) throws IOException {
        return FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    public synchronized void append(List<String> command) {
        appendBatch(List.of(command));
    }

    public synchronized void appendBatch(List<List<String>> commands) {
        checkHealthy();
        if (closed.get()) throw new IllegalStateException("AOF logger is closed");
        List<List<String>> copy = commands.stream().map(List::copyOf).toList();
        synchronized (enqueueLock) {
            queue.add(new CommandTask(copy));
        }
    }

    public synchronized void appendFromShard(List<String> command) {
        checkHealthy();
        if (closed.get()) throw new IllegalStateException("AOF logger is closed");
        synchronized (enqueueLock) {
            queue.add(new CommandTask(List.of(List.copyOf(command))));
        }
    }

    public synchronized CompletableFuture<Void> rewriteAsync(Supplier<List<List<String>>> snapshot) {
        checkHealthy();
        if (closed.get()) throw new IllegalStateException("AOF logger is closed");
        CompletableFuture<Void> result = new CompletableFuture<>();
        synchronized (enqueueLock) {
            queue.add(new RewriteTask(snapshot, result));
        }
        return result;
    }

    public void replay(Consumer<List<String>> commandConsumer) throws IOException {
        if (!Files.exists(path)) return;
        byte[] bytes = Files.readAllBytes(path);
        int offset = 0;
        while (offset < bytes.length) {
            try {
                ParsedCommand parsed = parseCommand(bytes, offset);
                offset = parsed.nextOffset;
                commandConsumer.accept(parsed.command);
            } catch (IncompleteAofException ignored) {
                return;
            }
        }
    }

    public Path getPath() {
        return path;
    }

    private void runWriter() {
        long lastForce = System.nanoTime();
        try {
            while (true) {
                Task task = queue.poll(100, TimeUnit.MILLISECONDS);
                if (task instanceof StopTask) {
                    channel.force(true);
                    return;
                }
                if (task instanceof CommandTask commandTask) {
                    for (List<String> command : commandTask.commands) writeFully(channel, encode(command));
                } else if (task instanceof RewriteTask rewriteTask) {
                    rewrite(rewriteTask);
                }
                if (System.nanoTime() - lastForce >= TimeUnit.SECONDS.toNanos(1)) {
                    channel.force(false);
                    lastForce = System.nanoTime();
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            fail(new IOException("AOF writer was interrupted", exception));
        } catch (IOException | RuntimeException exception) {
            fail(exception instanceof IOException ioException
                    ? ioException : new IOException("AOF writer failed", exception));
        }
    }

    private void rewrite(RewriteTask task) throws IOException {
        try (FileChannel output = FileChannel.open(temporaryPath, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            for (List<String> command : task.snapshot.get()) writeFully(output, encode(command));
            output.force(true);
        } catch (RuntimeException | IOException exception) {
            task.completion.completeExceptionally(exception);
            if (exception instanceof IOException ioException) throw ioException;
            throw exception;
        }
        channel.force(true);
        channel.close();
        try {
            Files.move(temporaryPath, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException atomicMoveFailure) {
            channel = openChannel(path);
            task.completion.completeExceptionally(atomicMoveFailure);
            throw atomicMoveFailure;
        }
        channel = openChannel(path);
        task.completion.complete(null);
    }

    private static ByteBuffer encode(List<String> command) {
        StringBuilder builder = new StringBuilder().append('*').append(command.size()).append("\r\n");
        for (String argument : command) {
            byte[] data = argument.getBytes(StandardCharsets.UTF_8);
            builder.append('$').append(data.length).append("\r\n").append(argument).append("\r\n");
        }
        return StandardCharsets.UTF_8.encode(builder.toString());
    }

    private static void writeFully(FileChannel target, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) target.write(buffer);
    }

    private void fail(IOException exception) {
        failure = exception;
        Task task;
        while ((task = queue.poll()) != null) {
            if (task instanceof RewriteTask rewriteTask) rewriteTask.completion.completeExceptionally(exception);
        }
    }

    private void checkHealthy() {
        if (failure != null) throw new IllegalStateException("AOF writer failed", failure);
    }

    @Override
    public synchronized void close() throws IOException {
        if (!closed.compareAndSet(false, true)) return;
        synchronized (enqueueLock) {
            queue.add(new StopTask());
        }
        try {
            writer.join(5000);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while closing AOF writer", exception);
        }
        if (writer.isAlive()) throw new IOException("AOF writer did not stop");
        if (channel.isOpen()) channel.close();
        checkHealthy();
    }

    private record ParsedCommand(List<String> command, int nextOffset) {}

    private static ParsedCommand parseCommand(byte[] bytes, int offset) throws IOException {
        Line countLine = line(bytes, offset);
        if (countLine.content.length() < 2 || countLine.content.charAt(0) != '*') {
            throw new IOException("Invalid AOF RESP array at byte " + offset);
        }
        int count;
        try {
            count = Integer.parseInt(countLine.content.substring(1));
        } catch (NumberFormatException exception) {
            throw new IOException("Invalid AOF array length", exception);
        }
        if (count < 1 || count > 1_000_000) throw new IOException("Invalid AOF array length: " + count);
        offset = countLine.nextOffset;
        List<String> command = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Line lengthLine = line(bytes, offset);
            if (lengthLine.content.isEmpty() || lengthLine.content.charAt(0) != '$') {
                throw new IOException("Invalid AOF bulk string at byte " + offset);
            }
            int length;
            try {
                length = Integer.parseInt(lengthLine.content.substring(1));
            } catch (NumberFormatException exception) {
                throw new IOException("Invalid AOF bulk length", exception);
            }
            if (length < 0 || length > bytes.length - lengthLine.nextOffset - 2) {
                if (length >= 0) throw new IncompleteAofException("Truncated AOF bulk string");
                throw new IOException("Invalid AOF bulk string length");
            }
            int end = lengthLine.nextOffset + length;
            if (bytes[end] != '\r' || bytes[end + 1] != '\n') throw new IOException("Invalid AOF bulk terminator");
            command.add(new String(bytes, lengthLine.nextOffset, length, StandardCharsets.UTF_8));
            offset = end + 2;
        }
        return new ParsedCommand(List.copyOf(command), offset);
    }

    private record Line(String content, int nextOffset) {}

    private static Line line(byte[] bytes, int offset) throws IOException {
        int end = offset;
        while (end + 1 < bytes.length && !(bytes[end] == '\r' && bytes[end + 1] == '\n')) end++;
        if (end + 1 >= bytes.length) throw new IncompleteAofException("Truncated AOF line");
        return new Line(new String(bytes, offset, end - offset, StandardCharsets.US_ASCII), end + 2);
    }

    private static final class IncompleteAofException extends IOException {
        private IncompleteAofException(String message) {
            super(message);
        }
    }
}
