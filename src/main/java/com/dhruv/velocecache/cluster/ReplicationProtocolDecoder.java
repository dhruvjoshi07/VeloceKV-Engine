package com.dhruv.velocecache.cluster;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

final class ReplicationProtocolDecoder extends ByteToMessageDecoder {
    record SnapshotPayload(byte[] bytes) {}

    @Override
    protected void decode(ChannelHandlerContext context, ByteBuf input, List<Object> output) {
        if (!input.isReadable()) return;
        input.markReaderIndex();
        byte prefix = input.readByte();
        if (prefix == '+' || prefix == '-') {
            String line = readLine(input);
            if (line == null) {
                input.resetReaderIndex();
                return;
            }
            output.add((char) prefix + line);
            return;
        }
        if (prefix == '$') {
            Long length = readLength(input);
            if (length == null || length < 0 || length > Integer.MAX_VALUE) {
                input.resetReaderIndex();
                return;
            }
            if (input.readableBytes() < length + 2) {
                input.resetReaderIndex();
                return;
            }
            byte[] payload = new byte[length.intValue()];
            input.readBytes(payload);
            if (input.readByte() != '\r' || input.readByte() != '\n') {
                throw new IllegalArgumentException("Invalid replication bulk payload terminator");
            }
            output.add(new SnapshotPayload(payload));
            return;
        }
        if (prefix == '*') {
            Long count = readLength(input);
            if (count == null || count < 0 || count > 1_000_000) {
                input.resetReaderIndex();
                return;
            }
            List<String> command = new ArrayList<>(count.intValue());
            for (int i = 0; i < count; i++) {
                if (!input.isReadable() || input.readByte() != '$') {
                    input.resetReaderIndex();
                    return;
                }
                Long length = readLength(input);
                if (length == null || length < 0 || length > Integer.MAX_VALUE
                        || input.readableBytes() < length + 2) {
                    input.resetReaderIndex();
                    return;
                }
                command.add(input.readCharSequence(length.intValue(), StandardCharsets.UTF_8).toString());
                if (input.readByte() != '\r' || input.readByte() != '\n') {
                    throw new IllegalArgumentException("Invalid replication command terminator");
                }
            }
            output.add(List.copyOf(command));
            return;
        }
        input.resetReaderIndex();
        throw new IllegalArgumentException("Unsupported replication frame prefix: " + (char) prefix);
    }

    private static Long readLength(ByteBuf input) {
        String line = readLine(input);
        if (line == null) return null;
        try {
            return Long.parseLong(line);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Invalid replication frame length", exception);
        }
    }

    private static String readLine(ByteBuf input) {
        int lf = input.indexOf(input.readerIndex(), input.writerIndex(), (byte) '\n');
        if (lf < 0) return null;
        int length = lf - input.readerIndex();
        if (length == 0 || input.getByte(lf - 1) != '\r') {
            throw new IllegalArgumentException("Invalid replication line ending");
        }
        String line = input.readCharSequence(length - 1, StandardCharsets.US_ASCII).toString();
        input.skipBytes(2);
        return line;
    }
}
