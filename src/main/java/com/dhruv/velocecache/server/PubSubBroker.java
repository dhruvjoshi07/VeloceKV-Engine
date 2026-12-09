package com.dhruv.velocecache.server;

import com.dhruv.velocecache.protocol.RespEncoder;
import io.netty.channel.Channel;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class PubSubBroker {
    private final ConcurrentHashMap<String, Set<Channel>> channelSubscribers = new ConcurrentHashMap<>();

    public void subscribe(Channel channel, String topic) {
        channelSubscribers.computeIfAbsent(topic, ignored -> ConcurrentHashMap.newKeySet()).add(channel);
    }

    public void unsubscribe(Channel channel, String topic) {
        Set<Channel> subscribers = channelSubscribers.get(topic);
        if (subscribers == null) return;
        subscribers.remove(channel);
        if (subscribers.isEmpty()) channelSubscribers.remove(topic, subscribers);
    }

    public void unsubscribeAll(Channel channel) {
        for (String topic : new ArrayList<>(channelSubscribers.keySet())) unsubscribe(channel, topic);
    }

    public int publish(String topic, String message) {
        Set<Channel> subscribers = channelSubscribers.get(topic);
        if (subscribers == null) return 0;
        int recipients = 0;
        for (Channel channel : subscribers) {
            if (!channel.isActive()) {
                unsubscribe(channel, topic);
                continue;
            }
            channel.writeAndFlush(RespEncoder.array(channel.alloc(), List.of("message", topic, message)))
                    .addListener(future -> {
                        if (!future.isSuccess() || !channel.isActive()) unsubscribe(channel, topic);
                    });
            recipients++;
        }
        return recipients;
    }

    public int subscriberCount(String topic) {
        Set<Channel> subscribers = channelSubscribers.get(topic);
        if (subscribers == null) return 0;
        subscribers.removeIf(channel -> !channel.isActive());
        if (subscribers.isEmpty()) {
            channelSubscribers.remove(topic, subscribers);
            return 0;
        }
        return subscribers.size();
    }
}
