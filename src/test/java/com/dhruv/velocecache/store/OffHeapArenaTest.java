package com.dhruv.velocecache.store;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OffHeapArenaTest {

    @Test
    void roundTripsAndReusesSlotsAcrossSizeClasses() {
        int[] lengths = {1, 200, 1_000, 3_000, 10_000, 70_000};
        try (OffHeapArena arena = new OffHeapArena()) {
            for (int length : lengths) {
                byte[] contents = new byte[length];
                for (int i = 0; i < contents.length; i++) contents[i] = (byte) (i * 31);

                OffHeapArena.Pointer pointer = arena.allocate(contents);
                assertArrayEquals(contents, arena.read(pointer));
                arena.release(pointer);
                assertThrows(IllegalArgumentException.class, () -> arena.read(pointer));

                OffHeapArena.Pointer reused = arena.allocate(contents);
                assertEquals(pointer.slabClass(), reused.slabClass());
                assertEquals(pointer.slabIndex(), reused.slabIndex());
                assertEquals(pointer.offset(), reused.offset());
                assertArrayEquals(contents, arena.read(reused));
                arena.release(reused);
            }
        }
    }

    @Test
    void largeAllocationsSkipFreedSlotsThatAreTooSmall() {
        try (OffHeapArena arena = new OffHeapArena()) {
            OffHeapArena.Pointer smaller = arena.allocate(new byte[70_000]);
            arena.release(smaller);

            byte[] largerValue = new byte[150_000];
            largerValue[largerValue.length - 1] = 42;
            OffHeapArena.Pointer larger = arena.allocate(largerValue);

            assertArrayEquals(largerValue, arena.read(larger));
            assertThrows(IllegalArgumentException.class, () -> arena.read(smaller));
            arena.release(larger);
        }
    }

    @Test
    void appendUsesAvailableCapacityThenMovesAndReleasesOldSlot() {
        try (OffHeapArena arena = new OffHeapArena()) {
            OffHeapArena.Pointer pointer = arena.allocate(new byte[10]);
            OffHeapArena.Pointer inPlace = arena.append(pointer, new byte[20]);
            assertEquals(pointer.slabIndex(), inPlace.slabIndex());
            assertEquals(30, inPlace.length());

            OffHeapArena.Pointer moved = arena.append(inPlace, new byte[40]);
            assertEquals(70, moved.length());
            assertThrows(IllegalArgumentException.class, () -> arena.read(inPlace));
            assertEquals(70, arena.read(moved).length);
            arena.release(moved);
        }
    }
}
