package com.dhruv.velocecache.ai;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public final class HnswIndex {
    public record SearchResult(String id, float score) {}
    private record Candidate(Node node, float score) {}

    private static final class Node {
        final String id;
        final float[] vector;
        final List<List<Node>> neighbors;
        volatile boolean deleted;

        Node(String id, float[] vector, int level) {
            this.id = id;
            this.vector = vector;
            neighbors = new ArrayList<>(level + 1);
            for (int i = 0; i <= level; i++) neighbors.add(new ArrayList<>());
        }

        int maxLevel() {
            return neighbors.size() - 1;
        }
    }

    private final int dimensions;
    private final int m;
    private final int mMax0;
    private final int efConstruction;
    private final int efSearch;
    private final double mL;
    private final Map<String, Node> nodes = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private Node entryPoint;

    public HnswIndex(int dimensions) {
        this(dimensions, 16, 200, 100);
    }

    public HnswIndex(int dimensions, int m, int efConstruction, int efSearch) {
        if (dimensions <= 0) throw new IllegalArgumentException("dimensions must be positive");
        if (m < 2 || m > Integer.MAX_VALUE / 2) {
            throw new IllegalArgumentException("M must be between 2 and " + Integer.MAX_VALUE / 2);
        }
        if (efConstruction <= 0 || efSearch <= 0) {
            throw new IllegalArgumentException("efConstruction and efSearch must be positive");
        }
        this.dimensions = dimensions;
        this.m = m;
        this.mMax0 = m * 2;
        this.efConstruction = efConstruction;
        this.efSearch = efSearch;
        this.mL = 1.0 / Math.log(m);
    }

    public void add(String id, float[] rawVector) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("id cannot be empty");
        float[] vector = normalizedVector(rawVector);
        lock.writeLock().lock();
        try {
            Node previous = nodes.get(id);
            if (previous != null) previous.deleted = true;

            Node newNode = new Node(id, vector, randomLevel());
            nodes.put(id, newNode);
            if (entryPoint == null) {
                entryPoint = newNode;
                return;
            }

            Node current = entryPoint;
            for (int layer = entryPoint.maxLevel(); layer > newNode.maxLevel(); layer--) {
                current = greedySearch(vector, current, layer);
            }

            for (int layer = Math.min(newNode.maxLevel(), entryPoint.maxLevel()); layer >= 0; layer--) {
                List<Candidate> candidates = searchLayer(vector, current, efConstruction, layer);
                int maxLinks = layer == 0 ? mMax0 : m;
                List<Node> selected = candidates.stream()
                        .limit(maxLinks)
                        .map(Candidate::node)
                        .toList();
                newNode.neighbors.get(layer).addAll(selected);
                for (Node neighbor : selected) {
                    List<Node> links = neighbor.neighbors.get(layer);
                    links.add(newNode);
                    pruneConnections(neighbor, links, maxLinks);
                }
                if (!candidates.isEmpty()) {
                    current = candidates.get(0).node();
                }
            }

            if (newNode.maxLevel() > entryPoint.maxLevel()) entryPoint = newNode;
        } finally {
            lock.writeLock().unlock();
        }
    }

    private Node greedySearch(float[] query, Node start, int layer) {
        Node current = start;
        float currentScore = similarity(query, current.vector);
        boolean improved;
        do {
            improved = false;
            if (layer >= current.neighbors.size()) return current;
            for (Node candidate : current.neighbors.get(layer)) {
                if (candidate.deleted) continue;
                float score = similarity(query, candidate.vector);
                if (score > currentScore) {
                    current = candidate;
                    currentScore = score;
                    improved = true;
                }
            }
        } while (improved);
        return current;
    }

    private void pruneConnections(Node base, List<Node> links, int maxLinks) {
        links.sort(Comparator.comparingDouble((Node node) -> similarity(base.vector, node.vector)).reversed());
        while (links.size() > maxLinks) links.remove(links.size() - 1);
    }

    private List<Candidate> searchLayer(float[] query, Node entry, int ef, int layer) {
        Set<Node> visited = new HashSet<>();
        Comparator<Candidate> bestFirst = Comparator.comparingDouble(Candidate::score).reversed();
        Comparator<Candidate> worstFirst = Comparator.comparingDouble(Candidate::score);
        PriorityQueue<Candidate> candidates = new PriorityQueue<>(bestFirst);
        PriorityQueue<Candidate> best = new PriorityQueue<>(worstFirst);
        Candidate initial = new Candidate(entry, similarity(query, entry.vector));
        visited.add(entry);
        candidates.add(initial);
        best.add(initial);

        while (!candidates.isEmpty()) {
            Candidate current = candidates.poll();
            Candidate worst = best.peek();
            if (best.size() >= ef && worst != null && current.score() < worst.score()) break;
            if (layer >= current.node().neighbors.size()) continue;
            for (Node neighbor : current.node().neighbors.get(layer)) {
                if (!visited.add(neighbor)) continue;
                float score = similarity(query, neighbor.vector);
                worst = best.peek();
                if (best.size() < ef || (worst != null && score > worst.score())) {
                    Candidate result = new Candidate(neighbor, score);
                    candidates.add(result);
                    best.add(result);
                    if (best.size() > ef) best.poll();
                }
            }
        }
        List<Candidate> results = new ArrayList<>(best);
        results.sort(bestFirst);
        return results;
    }

    public List<SearchResult> search(float[] rawQuery, int topK) {
        if (topK < 0) throw new IllegalArgumentException("topK cannot be negative");
        if (topK == 0) return List.of();
        float[] query = normalizedVector(rawQuery);
        lock.readLock().lock();
        try {
            if (entryPoint == null) return List.of();
            Node current = entryPoint;
            for (int layer = entryPoint.maxLevel(); layer >= 1; layer--) {
                current = greedySearch(query, current, layer);
            }
            int ef = Math.max(efSearch, topK);
            return searchLayer(query, current, ef, 0).stream()
                    .filter(result -> !result.node().deleted)
                    .map(result -> new SearchResult(result.node().id, result.score()))
                    .limit(topK)
                    .toList();
        } finally {
            lock.readLock().unlock();
        }
    }

    public boolean delete(String id) {
        lock.writeLock().lock();
        try {
            Node node = nodes.get(id);
            if (node == null || node.deleted) return false;
            node.deleted = true;
            return true;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public int dimensions() {
        return dimensions;
    }

    public int size() {
        lock.readLock().lock();
        try {
            return (int) nodes.values().stream().filter(node -> !node.deleted).count();
        } finally {
            lock.readLock().unlock();
        }
    }

    private float[] normalizedVector(float[] raw) {
        if (raw.length != dimensions) {
            throw new IllegalArgumentException("Expected " + dimensions + " dimensions, got " + raw.length);
        }
        for (float value : raw) {
            if (!Float.isFinite(value)) throw new IllegalArgumentException("Vector values must be finite");
        }
        return VectorMath.normalize(raw);
    }

    private int randomLevel() {
        double random = Math.max(1e-12, ThreadLocalRandom.current().nextDouble());
        return Math.min(32, (int) (-Math.log(random) * mL));
    }

    private static float similarity(float[] left, float[] right) {
        return VectorMath.dotProduct(left, right);
    }
}
