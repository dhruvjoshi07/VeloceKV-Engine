package com.dhruv.velocecache.cluster;

import com.dhruv.velocecache.protocol.RespEncoder;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class ReplicationBacklog {
    public record OffsetFrame(long offset, List<String> command, int encodedBytes) {}

    private static final int MAX_FRAMES = 10_000;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final AtomicLong masterOffset = new AtomicLong();
    private final Deque<OffsetFrame> backlog = new ArrayDeque<>();
    private final Set<Channel> replicaChannels = ConcurrentHashMap.newKeySet();
    private String masterRunId = newRunId();
    private int backlogBytes;

    public synchronized OffsetFrame append(List<String> command) {
        List<String> copy = List.copyOf(command);
        int encodedBytes = encodedLength(copy);
        OffsetFrame frame = new OffsetFrame(masterOffset.incrementAndGet(), copy, encodedBytes);
        backlog.addLast(frame);
        backlogBytes += encodedBytes;
        while (backlog.size() > MAX_FRAMES || backlogBytes > MAX_BYTES) {
            OffsetFrame removed = backlog.removeFirst();
            backlogBytes -= removed.encodedBytes();
        }

        for (Channel channel : replicaChannels) {
            if (!channel.isActive()) {
                replicaChannels.remove(channel);
                continue;
            }
            channel.write(RespEncoder.array(channel.alloc(), copy));
        }
        for (Channel channel : replicaChannels) channel.flush();
        return frame;
    }

    public synchronized boolean partialResync(ChannelHandlerContext context, String runId, long offset) {
        if (!masterRunId.equals(runId) || !canContinueFrom(offset)) return false;
        replicaChannels.add(context.channel());
        context.channel().write(RespEncoder.simpleString(context.alloc(), "CONTINUE " + masterRunId));
        for (OffsetFrame frame : backlog) {
            if (frame.offset() > offset) context.channel().write(RespEncoder.array(context.alloc(), frame.command()));
        }
        context.flush();
        return true;
    }

    public synchronized void fullResync(ChannelHandlerContext context, byte[] snapshot) {
        long offset = masterOffset.get();
        ByteBuf response = context.alloc().buffer(
                snapshot.length + 96);
        writeLine(response, "+FULLRESYNC " + masterRunId + " " + offset);
        writeLine(response, "$" + snapshot.length);
        response.writeBytes(snapshot);
        response.writeByte('\r').writeByte('\n');
        replicaChannels.add(context.channel());
        context.writeAndFlush(response);
    }

    public void removeReplica(Channel channel) {
        replicaChannels.remove(channel);
    }

    public boolean isReplica(Channel channel) {
        return replicaChannels.contains(channel);
    }

    public synchronized boolean canContinueFrom(long offset) {
        if (offset < 0 || offset > masterOffset.get()) return false;
        if (offset == masterOffset.get()) return true;
        OffsetFrame oldest = backlog.peekFirst();
        return oldest != null && offset >= oldest.offset() - 1;
    }

    public synchronized List<OffsetFrame> framesAfter(long offset) {
        if (!canContinueFrom(offset)) return List.of();
        List<OffsetFrame> result = new ArrayList<>();
        for (OffsetFrame frame : backlog) if (frame.offset() > offset) result.add(frame);
        return List.copyOf(result);
    }

    public long masterOffset() {
        return masterOffset.get();
    }

    public synchronized String masterRunId() {
        return masterRunId;
    }

    public synchronized void newMasterRunId() {
        masterRunId = newRunId();
        backlog.clear();
        backlogBytes = 0;
        masterOffset.set(0);
    }

    public int replicaCount() {
        replicaChannels.removeIf(channel -> !channel.isActive());
        return replicaChannels.size();
    }

    public static int encodedLength(List<String> command) {
        int size = 1 + Integer.toString(command.size()).length() + 2;
        for (String argument : command) {
            int bytes = argument.getBytes(StandardCharsets.UTF_8).length;
            size += 1 + Integer.toString(bytes).length() + 2 + bytes + 2;
        }
        return size;
    }

    private static void writeLine(ByteBuf output, String line) {
        output.writeCharSequence(line, StandardCharsets.US_ASCII);
        output.writeByte('\r').writeByte('\n');
    }

    private static String newRunId() {
        byte[] bytes = new byte[20];
        RANDOM.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }
}
