package com.dhruv.velocecache.store;

public record StreamId(long millis, long sequence) implements Comparable<StreamId> {
    public StreamId {
        if (millis < 0 || sequence < 0) throw new IllegalArgumentException("Stream ID values cannot be negative");
    }

    public static StreamId parse(String value) {
        String[] parts = value.split("-", -1);
        if (parts.length != 2) throw new IllegalArgumentException("Invalid stream ID: " + value);
        try {
            return new StreamId(Long.parseLong(parts[0]), Long.parseLong(parts[1]));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Invalid stream ID: " + value, exception);
        }
    }

    @Override
    public int compareTo(StreamId other) {
        int millisOrder = Long.compare(millis, other.millis);
        return millisOrder != 0 ? millisOrder : Long.compare(sequence, other.sequence);
    }

    @Override
    public String toString() {
        return millis + "-" + sequence;
    }
}
