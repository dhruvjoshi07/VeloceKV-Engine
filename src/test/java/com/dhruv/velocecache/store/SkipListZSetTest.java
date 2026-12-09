package com.dhruv.velocecache.store;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class SkipListZSetTest {

    @Test
    void ordersByScoreAndLexicalTieBreak() {
        SkipListZSet zset = new SkipListZSet();

        zset.add("charlie", 10);
        zset.add("alice", 10);
        zset.add("bob", 10);

        assertEquals(List.of("alice", "bob", "charlie"), zset.range(0, -1, false));
    }

    @Test
    void updatesScoreAndMovesMember() {
        SkipListZSet zset = new SkipListZSet();
        zset.add("alice", 100);
        zset.add("bob", 200);

        assertEquals(0, zset.add("alice", 300));
        assertEquals(List.of("bob", "alice"), zset.range(0, -1, false));
        assertEquals(300d, zset.score("alice"));
    }

    @Test
    void supportsNegativeRangesAndRank() {
        SkipListZSet zset = new SkipListZSet();
        zset.add("a", 1);
        zset.add("b", 2);
        zset.add("c", 3);

        assertEquals(List.of("b", "c"), zset.range(-2, -1, false));
        assertEquals(1L, zset.rank("b"));
        assertNull(zset.rank("missing"));
    }

    @Test
    void removeAndWithScores() {
        SkipListZSet zset = new SkipListZSet();
        zset.add("a", 1);
        zset.add("b", 2.5);

        assertEquals(List.of("a", "1", "b", "2.5"), zset.range(0, -1, true));
        assertEquals(1, zset.remove("a"));
        assertEquals(0, zset.remove("a"));
        assertEquals(1, zset.size());
    }
}
