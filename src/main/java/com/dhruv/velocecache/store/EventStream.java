package com.dhruv.velocecache.store;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

public final class EventStream {
    public record Entry(StreamId id, Map<String, String> fields) {}

    private final NavigableMap<StreamId, Map<String, String>> entries = new TreeMap<>();
    private StreamId lastId = new StreamId(0, 0);

    public String add(String requestedId, Map<String, String> fields) {
        StreamId id = requestedId.equals("*") ? nextId() : StreamId.parse(requestedId);
        if (id.compareTo(lastId) <= 0) {
            throw new IllegalArgumentException("The ID specified in XADD must be greater than the stream top item");
        }
        entries.put(id, new LinkedHashMap<>(fields));
        lastId = id;
        return id.toString();
    }

    private StreamId nextId() {
        long now = System.currentTimeMillis();
        if (now > lastId.millis()) return new StreamId(now, 0);
        if (lastId.sequence() < Long.MAX_VALUE) return new StreamId(lastId.millis(), lastId.sequence() + 1);
        if (lastId.millis() == Long.MAX_VALUE) throw new IllegalStateException("Stream ID space exhausted");
        return new StreamId(lastId.millis() + 1, 0);
    }

    public int size() {
        return entries.size();
    }

    public List<Entry> range(StreamId start, StreamId end, int count) {
        if (start.compareTo(end) > 0) return List.of();
        List<Entry> result = new ArrayList<>();
        for (Map.Entry<StreamId, Map<String, String>> entry : entries.subMap(start, true, end, true).entrySet()) {
            result.add(copy(entry));
            if (count > 0 && result.size() >= count) break;
        }
        return result;
    }

    public List<Entry> readAfter(StreamId id, int count) {
        List<Entry> result = new ArrayList<>();
        for (Map.Entry<StreamId, Map<String, String>> entry : entries.tailMap(id, false).entrySet()) {
            result.add(copy(entry));
            if (count > 0 && result.size() >= count) break;
        }
        return result;
    }

    public List<Entry> entries() {
        return range(new StreamId(0, 0), new StreamId(Long.MAX_VALUE, Long.MAX_VALUE), 0);
    }

    public EventStream copy() {
        EventStream copy = new EventStream();
        for (Entry entry : entries()) copy.add(entry.id().toString(), entry.fields());
        return copy;
    }

    private static Entry copy(Map.Entry<StreamId, Map<String, String>> entry) {
        return new Entry(entry.getKey(), new LinkedHashMap<>(entry.getValue()));
    }
}
