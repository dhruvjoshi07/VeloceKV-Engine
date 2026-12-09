package com.dhruv.velocecache.store;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;

public final class OffHeapArena implements AutoCloseable {
    public record Pointer(int slabClass, int slabIndex, int offset, int length) {}

    private static final int SLAB_BYTES = 1 << 20;
    private static final int[] SIZE_CLASSES = {
            64, 256, 1_024, 4_096, 16_384, 65_536, 131_072, 262_144,
            524_288, 1_048_576, 2_097_152, 4_194_304
    };

    private static final class LargeBlock {
        final Arena arena;
        final MemorySegment memory;

        LargeBlock(int size) {
            arena = Arena.ofShared();
            memory = arena.allocate(size, 8);
        }
    }

    private static final class Slab {
        final MemorySegment memory;
        final int blockSize;
        final int[] freeOffsets;
        final boolean[] allocated;
        int freeCount;

        Slab(Arena arena, int blockSize, int slabBytes) {
            this.blockSize = blockSize;
            int slots = Math.max(1, slabBytes / blockSize);
            this.memory = arena.allocate((long) blockSize * slots, 8);
            this.freeOffsets = new int[slots];
            this.allocated = new boolean[slots];
            for (int i = 0; i < slots; i++) freeOffsets[i] = i * blockSize;
            this.freeCount = slots;
        }

        int allocateOffset() {
            if (freeCount == 0) return -1;
            int offset = freeOffsets[--freeCount];
            allocated[offset / blockSize] = true;
            return offset;
        }

        void releaseOffset(int offset) {
            int slot = offset / blockSize;
            if (slot < 0 || slot >= allocated.length || !allocated[slot]) {
                throw new IllegalStateException("Off-heap slot was already released");
            }
            allocated[slot] = false;
            freeOffsets[freeCount++] = offset;
        }

        boolean isAllocated(int offset) {
            return offset >= 0 && offset % blockSize == 0
                    && offset / blockSize < allocated.length && allocated[offset / blockSize];
        }
    }

    private final Arena arena = Arena.ofShared();
    private final List<List<Slab>> slabs = new ArrayList<>();
    private final List<LargeBlock> largeBlocks = new ArrayList<>();
    private boolean closed;

    public OffHeapArena() {
        for (int i = 0; i < SIZE_CLASSES.length; i++) slabs.add(new ArrayList<>());
    }

    public Pointer allocate(byte[] bytes) {
        ensureOpen();
        int sizeClass = classFor(bytes.length);
        if (sizeClass == SIZE_CLASSES.length) return allocateLarge(bytes);
        List<Slab> classSlabs = slabs.get(sizeClass);
        Slab slab = null;
        int slabIndex = -1;
        int offset = -1;
        for (int i = 0; i < classSlabs.size(); i++) {
            Slab candidate = classSlabs.get(i);
            if (sizeClass == SIZE_CLASSES.length && candidate.blockSize < bytes.length) continue;
            int allocatedOffset = candidate.allocateOffset();
            if (allocatedOffset >= 0) {
                slab = candidate;
                slabIndex = i;
                offset = allocatedOffset;
                break;
            }
        }
        if (slab == null) {
            int blockSize = SIZE_CLASSES[sizeClass];
            slab = new Slab(arena, blockSize, Math.max(SLAB_BYTES, blockSize));
            classSlabs.add(slab);
            slabIndex = classSlabs.size() - 1;
            offset = slab.allocateOffset();
        }
        if (bytes.length > 0) {
            slab.memory.asSlice(offset, bytes.length).copyFrom(MemorySegment.ofArray(bytes));
        }
        return new Pointer(sizeClass, slabIndex, offset, bytes.length);
    }

    public byte[] read(Pointer pointer) {
        ensureOpen();
        if (pointer.slabClass == SIZE_CLASSES.length) {
            LargeBlock block = largeBlock(pointer);
            if (pointer.offset != 0 || pointer.length < 0 || pointer.length > block.memory.byteSize()) {
                throw new IllegalArgumentException("Invalid off-heap pointer bounds");
            }
            return block.memory.asSlice(pointer.offset, pointer.length).toArray(ValueLayout.JAVA_BYTE);
        }
        Slab slab = slab(pointer);
        if (pointer.length < 0 || !slab.isAllocated(pointer.offset)
                || pointer.length > slab.blockSize
                || (long) pointer.offset + pointer.length > slab.memory.byteSize()) {
            throw new IllegalArgumentException("Invalid off-heap pointer bounds");
        }
        return slab.memory.asSlice(pointer.offset, pointer.length).toArray(ValueLayout.JAVA_BYTE);
    }

    public void release(Pointer pointer) {
        ensureOpen();
        if (pointer.slabClass == SIZE_CLASSES.length) {
            LargeBlock block = largeBlock(pointer);
            if (pointer.offset != 0 || pointer.length < 0 || pointer.length > block.memory.byteSize()) {
                throw new IllegalArgumentException("Invalid off-heap pointer");
            }
            largeBlocks.set(pointer.slabIndex, null);
            block.arena.close();
            return;
        }
        Slab slab = slab(pointer);
        if (!slab.isAllocated(pointer.offset)
                || (long) pointer.offset + slab.blockSize > slab.memory.byteSize()) {
            throw new IllegalArgumentException("Invalid off-heap pointer");
        }
        slab.releaseOffset(pointer.offset);
    }

    public int getSlabCount() {
        return slabs.stream().mapToInt(List::size).sum()
                + (int) largeBlocks.stream().filter(java.util.Objects::nonNull).count();
    }

    private Slab slab(Pointer pointer) {
        if (pointer.slabClass < 0 || pointer.slabClass >= SIZE_CLASSES.length) {
            throw new IllegalArgumentException("Invalid off-heap slab class");
        }
        List<Slab> classSlabs = slabs.get(pointer.slabClass);
        if (pointer.slabIndex < 0 || pointer.slabIndex >= classSlabs.size()) {
            throw new IllegalArgumentException("Invalid off-heap slab index");
        }
        return classSlabs.get(pointer.slabIndex);
    }

    private Pointer allocateLarge(byte[] bytes) {
        int size = alignedLargeBlockSize(bytes.length);
        LargeBlock block = new LargeBlock(size);
        if (bytes.length > 0) block.memory.asSlice(0, bytes.length).copyFrom(MemorySegment.ofArray(bytes));
        int index = largeBlocks.size();
        largeBlocks.add(block);
        return new Pointer(SIZE_CLASSES.length, index, 0, bytes.length);
    }

    private LargeBlock largeBlock(Pointer pointer) {
        if (pointer.slabIndex < 0 || pointer.slabIndex >= largeBlocks.size()) {
            throw new IllegalArgumentException("Invalid off-heap large block index");
        }
        LargeBlock block = largeBlocks.get(pointer.slabIndex);
        if (block == null) throw new IllegalArgumentException("Off-heap large block was already released");
        return block;
    }

    private static int classFor(int length) {
        for (int i = 0; i < SIZE_CLASSES.length; i++) {
            if (length <= SIZE_CLASSES[i]) return i;
        }
        return SIZE_CLASSES.length;
    }

    private static int alignedLargeBlockSize(int length) {
        long aligned = ((long) length + 7L) & ~7L;
        if (aligned > Integer.MAX_VALUE) throw new IllegalArgumentException("Off-heap value is too large");
        return (int) Math.max(8, aligned);
    }

    private void ensureOpen() {
        if (closed) throw new IllegalStateException("OffHeapArena is closed");
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            for (LargeBlock block : largeBlocks) if (block != null) block.arena.close();
            arena.close();
            largeBlocks.clear();
            slabs.clear();
        }
    }
}
