package com.dhruv.velocecache.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class RespEncoder {

    public static ByteBuf simpleString(ByteBufAllocator alloc, String msg) {
        byte[] bytes = ("+" + msg + "\r\n").getBytes(StandardCharsets.UTF_8);
        return alloc.buffer(bytes.length).writeBytes(bytes);
    }

    public static ByteBuf error(ByteBufAllocator alloc, String msg) {
        byte[] bytes = ("-" + msg + "\r\n").getBytes(StandardCharsets.UTF_8);
        return alloc.buffer(bytes.length).writeBytes(bytes);
    }

    public static ByteBuf integer(ByteBufAllocator alloc, long val) {
        byte[] bytes = (":" + val + "\r\n").getBytes(StandardCharsets.UTF_8);
        return alloc.buffer(bytes.length).writeBytes(bytes);
    }

    public static ByteBuf bulkString(ByteBufAllocator alloc, String val) {
        if (val == null) {
            return alloc.buffer(5).writeBytes("$-1\r\n".getBytes(StandardCharsets.UTF_8));
        }
        byte[] data = val.getBytes(StandardCharsets.UTF_8);
        byte[] header = ("$" + data.length + "\r\n").getBytes(StandardCharsets.UTF_8);
        return alloc.buffer(header.length + data.length + 2)
                .writeBytes(header)
                .writeBytes(data)
                .writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
    }

    public static ByteBuf array(ByteBufAllocator alloc, List<String> items) {
        ByteBuf buf = alloc.buffer(64);
        buf.writeBytes(("*" + items.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (String item : items) {
            if (item == null) {
                buf.writeBytes("$-1\r\n".getBytes(StandardCharsets.UTF_8));
            } else {
                byte[] data = item.getBytes(StandardCharsets.UTF_8);
                buf.writeBytes(("$" + data.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                buf.writeBytes(data).writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
            }
        }
        return buf;
    }

    public static ByteBuf resp3Map(ByteBufAllocator alloc, Map<String, String> map) {
        ByteBuf buf = alloc.buffer(128);
        buf.writeBytes(("%" + map.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (var entry : map.entrySet()) {
            byte[] key = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] value = entry.getValue().getBytes(StandardCharsets.UTF_8);
            buf.writeBytes(("$" + key.length + "\r\n").getBytes(StandardCharsets.UTF_8))
                    .writeBytes(key).writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
            buf.writeBytes(("$" + value.length + "\r\n").getBytes(StandardCharsets.UTF_8))
                    .writeBytes(value).writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
        }
        return buf;
    }
}
