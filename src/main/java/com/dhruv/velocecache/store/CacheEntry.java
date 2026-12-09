package com.dhruv.velocecache.store;

import com.dhruv.velocecache.store.CacheValue.*;

public final class CacheEntry {
    private volatile CacheValue value;
    private volatile long expiresAt;
    private volatile int lastAccessSec;
    private volatile int lfuFreq;

    public CacheEntry(CacheValue value, long expiresAt) {
        this.value = value;
        this.expiresAt = expiresAt;
        this.lastAccessSec = currentClockSec();
        this.lfuFreq = 5;
    }

    public static int currentClockSec() {
        return (int) ((System.currentTimeMillis() / 1000L) & 0x00FFFFFF);
    }

    public boolean isExpired() {
        return expiresAt != -1L && System.currentTimeMillis() >= expiresAt;
    }

    public synchronized void touch() {
        lastAccessSec = currentClockSec();
        if (lfuFreq < 255 && Math.random() < (1.0 / (lfuFreq * 10 + 1))) {
            lfuFreq++;
        }
    }

    public long idleSeconds() {
        int now = currentClockSec();
        int accessed = lastAccessSec;
        return now >= accessed ? now - accessed : (0x00FFFFFF - accessed) + now;
    }

    public long estimateBytes() {
        long base = 64L;
        return switch (value) {
            case StringVal string -> base + string.value().length() * 2L;
            case ListVal list -> base + list.list().stream().mapToLong(item -> item.length() * 2L + 16).sum();
            case HashVal hash -> base + hash.map().entrySet().stream()
                    .mapToLong(entry -> (entry.getKey().length() + entry.getValue().length()) * 2L + 32).sum();
            case SetVal set -> base + set.set().stream().mapToLong(item -> item.length() * 2L + 16).sum();
            case ZSetVal zset -> base + zset.zset().size() * 96L;
        };
    }

    public CacheEntry copyWithValue(CacheValue newValue) {
        CacheEntry copy = new CacheEntry(newValue, expiresAt);
        copy.lastAccessSec = lastAccessSec;
        copy.lfuFreq = lfuFreq;
        return copy;
    }

    public CacheValue getValue() { return value; }
    public void setValue(CacheValue value) { this.value = value; }
    public long getExpiresAt() { return expiresAt; }
    public void setExpiresAt(long expiresAt) { this.expiresAt = expiresAt; }
    public int getLfuFreq() { return lfuFreq; }
}
