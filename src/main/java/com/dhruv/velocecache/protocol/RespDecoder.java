package com.dhruv.velocecache.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class RespDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (in.isReadable()) {
            in.markReaderIndex();
            byte prefix = in.readByte();

            if (prefix == '*') {
                Long arrayLength = readLongLine(in);
                if (arrayLength == null || arrayLength < 0 || arrayLength > Integer.MAX_VALUE) {
                    in.resetReaderIndex();
                    return;
                }

                List<String> command = new ArrayList<>(arrayLength.intValue());
                boolean complete = true;
                for (int i = 0; i < arrayLength; i++) {
                    if (!in.isReadable()) {
                        complete = false;
                        break;
                    }
                    if (in.readByte() != '$') {
                        complete = false;
                        break;
                    }
                    Long bulkLength = readLongLine(in);
                    if (bulkLength == null || bulkLength < 0
                            || bulkLength > Integer.MAX_VALUE
                            || in.readableBytes() < bulkLength + 2) {
                        complete = false;
                        break;
                    }
                    String argument = in.readCharSequence(bulkLength.intValue(), StandardCharsets.UTF_8).toString();
                    if (in.readByte() != '\r' || in.readByte() != '\n') {
                        complete = false;
                        break;
                    }
                    command.add(argument);
                }

                if (!complete) {
                    in.resetReaderIndex();
                    return;
                }
                out.add(command);
            } else {
                in.resetReaderIndex();
                String line = readLine(in);
                if (line == null) {
                    return;
                }
                String[] parts = line.trim().split("\\s+");
                if (parts.length > 0 && !parts[0].isEmpty()) {
                    out.add(List.of(parts));
                }
            }
        }
    }

    private Long readLongLine(ByteBuf in) {
        String line = readLine(in);
        if (line == null) {
            return null;
        }
        try {
            return Long.parseLong(line);
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    private String readLine(ByteBuf in) {
        int lf = in.indexOf(in.readerIndex(), in.writerIndex(), (byte) '\n');
        if (lf == -1) {
            return null;
        }
        int len = lf - in.readerIndex();
        if (len > 0 && in.getByte(in.readerIndex() + len - 1) == '\r') {
            len--;
        }
        String line = in.readCharSequence(len, StandardCharsets.UTF_8).toString();
        in.skipBytes(in.getByte(in.readerIndex()) == '\r' ? 2 : 1);
        return line;
    }
}
