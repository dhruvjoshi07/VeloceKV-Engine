package com.dhruv.velocecache.server;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class ClientSession {
    private boolean inTransaction;
    private final List<List<String>> queuedCommands = new ArrayList<>();
    private final Map<String, Long> watchedVersions = new LinkedHashMap<>();
    private final Set<String> subscriptions = new LinkedHashSet<>();

    boolean inTransaction() { return inTransaction; }
    boolean inPubSubMode() { return !subscriptions.isEmpty(); }
    int subscriptionCount() { return subscriptions.size(); }
    Set<String> subscriptions() { return Set.copyOf(subscriptions); }
    Map<String, Long> watchedVersions() { return Map.copyOf(watchedVersions); }
    List<List<String>> queuedCommands() { return List.copyOf(queuedCommands); }

    void startTransaction() {
        inTransaction = true;
        queuedCommands.clear();
    }

    void queue(List<String> command) {
        queuedCommands.add(List.copyOf(command));
    }

    void watch(String key, long version) {
        watchedVersions.put(key, version);
    }

    boolean addSubscription(String channel) {
        return subscriptions.add(channel);
    }

    boolean removeSubscription(String channel) {
        return subscriptions.remove(channel);
    }

    void clearSubscriptions() {
        subscriptions.clear();
    }

    void clearTransaction() {
        inTransaction = false;
        queuedCommands.clear();
        watchedVersions.clear();
    }
}
