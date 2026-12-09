package com.dhruv.velocecache.store;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

public class SkipListZSet {
    private static final int MAX_LEVEL = 32;
    private static final double P = 0.25;

    private static final class Node {
        final String member;
        double score;
        final Node[] forward;

        Node(int level, String member, double score) {
            this.member = member;
            this.score = score;
            this.forward = new Node[level];
        }
    }

    private final Node head = new Node(MAX_LEVEL, null, Double.NEGATIVE_INFINITY);
    private final Map<String, Double> dict = new HashMap<>();
    private int level = 1;

    private int randomLevel() {
        int lvl = 1;
        while (lvl < MAX_LEVEL && ThreadLocalRandom.current().nextDouble() < P) {
            lvl++;
        }
        return lvl;
    }

    private int compare(double s1, String m1, double s2, String m2) {
        int cmp = Double.compare(s1, s2);
        return cmp != 0 ? cmp : m1.compareTo(m2);
    }

    public int add(String member, double score) {
        Double existing = dict.get(member);
        if (existing != null) {
            if (Double.compare(existing, score) == 0) return 0;
            removeFromList(member, existing);
        }
        insertIntoList(member, score);
        dict.put(member, score);
        return existing == null ? 1 : 0;
    }

    private void insertIntoList(String member, double score) {
        Node[] update = new Node[MAX_LEVEL];
        Node curr = head;
        for (int i = level - 1; i >= 0; i--) {
            while (curr.forward[i] != null
                    && compare(curr.forward[i].score, curr.forward[i].member, score, member) < 0) {
                curr = curr.forward[i];
            }
            update[i] = curr;
        }
        int newLevel = randomLevel();
        if (newLevel > level) {
            for (int i = level; i < newLevel; i++) update[i] = head;
            level = newLevel;
        }
        Node newNode = new Node(newLevel, member, score);
        for (int i = 0; i < newLevel; i++) {
            newNode.forward[i] = update[i].forward[i];
            update[i].forward[i] = newNode;
        }
    }

    private boolean removeFromList(String member, double score) {
        Node[] update = new Node[MAX_LEVEL];
        Node curr = head;
        for (int i = level - 1; i >= 0; i--) {
            while (curr.forward[i] != null
                    && compare(curr.forward[i].score, curr.forward[i].member, score, member) < 0) {
                curr = curr.forward[i];
            }
            update[i] = curr;
        }
        Node target = curr.forward[0];
        if (target != null && target.member.equals(member)) {
            for (int i = 0; i < level; i++) {
                if (update[i].forward[i] != target) break;
                update[i].forward[i] = target.forward[i];
            }
            while (level > 1 && head.forward[level - 1] == null) level--;
            return true;
        }
        return false;
    }

    public int remove(String member) {
        Double score = dict.remove(member);
        if (score == null) return 0;
        removeFromList(member, score);
        return 1;
    }

    public Double score(String member) {
        return dict.get(member);
    }

    public Long rank(String member) {
        if (!dict.containsKey(member)) return null;
        long index = 0;
        Node curr = head.forward[0];
        while (curr != null) {
            if (curr.member.equals(member)) return index;
            index++;
            curr = curr.forward[0];
        }
        return null;
    }

    public List<String> range(int start, int stop, boolean withScores) {
        int size = dict.size();
        if (size == 0) return List.of();
        if (start < 0) start = Math.max(0, size + start);
        if (stop < 0) stop = size + stop;
        if (start > stop || start >= size) return List.of();
        stop = Math.min(stop, size - 1);

        List<String> result = new ArrayList<>();
        Node curr = head.forward[0];
        int index = 0;
        while (curr != null && index <= stop) {
            if (index >= start) {
                result.add(curr.member);
                if (withScores) {
                    result.add(curr.score == Math.floor(curr.score) && !Double.isInfinite(curr.score)
                            ? Long.toString((long) curr.score)
                            : Double.toString(curr.score));
                }
            }
            index++;
            curr = curr.forward[0];
        }
        return result;
    }

    public int size() {
        return dict.size();
    }

    public SkipListZSet copy() {
        SkipListZSet copy = new SkipListZSet();
        Node current = head.forward[0];
        while (current != null) {
            copy.add(current.member, current.score);
            current = current.forward[0];
        }
        return copy;
    }
}
