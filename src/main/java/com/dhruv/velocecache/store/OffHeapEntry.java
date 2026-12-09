package com.dhruv.velocecache.store;

public final class OffHeapEntry {
    private final int slabClass;
    private final int slabIndex;
    private final int offset;
    private final int length;
    private final long estimatedBytes;
    private volatile long expiresAt;
    private volatile int lastAccessSec;
    private volatile int lfuFreq;

    public OffHeapEntry(OffHeapArena.Pointer pointer, long expiresAt, long estimatedBytes) {
        this(pointer.slabClass(), pointer.slabIndex(), pointer.offset(), pointer.length(),
                expiresAt, estimatedBytes, currentClockSec(), 5);
    }

    private OffHeapEntry(int slabClass, int slabIndex, int offset, int length,
                         long expiresAt, long estimatedBytes, int lastAccessSec, int lfuFreq) {
        this.slabClass = slabClass;
        this.slabIndex = slabIndex;
        this.offset = offset;
        this.length = length;
        this.expiresAt = expiresAt;
        this.estimatedBytes = estimatedBytes;
        this.lastAccessSec = lastAccessSec;
        this.lfuFreq = lfuFreq;
    }

    public OffHeapArena.Pointer pointer() {
        return new OffHeapArena.Pointer(slabClass, slabIndex, offset, length);
    }

    public OffHeapEntry replaceValue(OffHeapArena.Pointer pointer, long expiresAt, long estimatedBytes) {
        return new OffHeapEntry(pointer.slabClass(), pointer.slabIndex(), pointer.offset(), pointer.length(),
                expiresAt, estimatedBytes, lastAccessSec, lfuFreq);
    }

    public boolean isExpired() {
        return expiresAt != -1L && System.currentTimeMillis() >= expiresAt;
    }

    public synchronized void touch() {
        lastAccessSec = currentClockSec();
        if (lfuFreq < 255 && Math.random() < 1.0 / (lfuFreq * 10 + 1)) lfuFreq++;
    }

    public long idleSeconds() {
        int now = currentClockSec();
        int accessed = lastAccessSec;
        return now >= accessed ? now - accessed : (0x00FFFFFF - accessed) + now;
    }

    public int lfuFrequency() { return lfuFreq; }
    public long expiresAt() { return expiresAt; }
    public void setExpiresAt(long expiresAt) { this.expiresAt = expiresAt; }
    public int valueLength() { return length; }
    public long estimatedBytes() { return estimatedBytes; }

    private static int currentClockSec() {
        return (int) ((System.currentTimeMillis() / 1000L) & 0x00FFFFFF);
    }
}
