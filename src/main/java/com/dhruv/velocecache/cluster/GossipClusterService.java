package com.dhruv.velocecache.cluster;

import com.dhruv.velocecache.protocol.RespEncoder;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class GossipClusterService implements AutoCloseable {
    public enum HealthState { ONLINE, PFAIL, FAIL }

    public record PeerNode(String nodeId, String host, int port, ReplicationManager.Role role,
                           String masterNodeId, long replicationOffset, long epoch,
                           long lastSeenMs, HealthState healthState) {
        private PeerNode seenNow() {
            return new PeerNode(nodeId, host, port, role, masterNodeId, replicationOffset,
                    epoch, System.currentTimeMillis(), HealthState.ONLINE);
        }

        private PeerNode withHealth(HealthState state) {
            return new PeerNode(nodeId, host, port, role, masterNodeId, replicationOffset,
                    epoch, lastSeenMs, state);
        }
    }

    private final String selfId = UUID.randomUUID().toString();
    private final int selfPort;
    private final long failTimeoutMs;
    private final ReplicationManager replicationManager;
    private final ConcurrentHashMap<String, PeerNode> peers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Set<String>> electionVotes = new ConcurrentHashMap<>();
    private final EventLoopGroup clientGroup = new NioEventLoopGroup(1);
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "velocecache-gossip");
        thread.setDaemon(true);
        return thread;
    });
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile long currentEpoch;
    private volatile long lastVotedEpoch = -1;
    private volatile long electionEpoch = -1;
    private volatile long electionStartedMs;
    private volatile String votedFor;
    private volatile String masterNodeId;

    public GossipClusterService(int selfPort, long failTimeoutMs,
                                ReplicationManager replicationManager, List<String> seeds) {
        if (selfPort < 1 || selfPort > 65_535) throw new IllegalArgumentException("cluster port is out of range");
        if (failTimeoutMs < 500) throw new IllegalArgumentException("cluster timeout must be at least 500ms");
        this.selfPort = selfPort;
        this.failTimeoutMs = failTimeoutMs;
        this.replicationManager = java.util.Objects.requireNonNull(replicationManager);
        this.masterNodeId = selfId;
        for (String seed : seeds) addPeerAddress(seed);
        scheduler.scheduleAtFixedRate(this::tickSafely, 500, 500, TimeUnit.MILLISECONDS);
    }

    public String selfId() {
        return selfId;
    }

    public Map<String, PeerNode> peers() {
        return Map.copyOf(peers);
    }

    public void addPeer(String host, int port) {
        if (host == null || host.isBlank() || port < 1 || port > 65_535 || port == selfPort) {
            throw new IllegalArgumentException("invalid cluster peer address");
        }
        String address = host + ":" + port;
        peers.putIfAbsent(address, new PeerNode(address, host, port, ReplicationManager.Role.MASTER,
                "", -1, 0, System.currentTimeMillis(), HealthState.PFAIL));
    }

    public io.netty.buffer.ByteBuf handleGossip(ChannelHandlerContext context, List<String> command) {
        if (command.size() < 7 || command.size() > 8) {
            return RespEncoder.error(context.alloc(), "ERR usage: GOSSIP <node-id> <port> <role> <offset> <epoch> <master-id> [peers]");
        }
        try {
            String nodeId = command.get(1);
            int port = Integer.parseInt(command.get(2));
            ReplicationManager.Role role = ReplicationManager.Role.valueOf(command.get(3).toUpperCase(Locale.ROOT));
            long offset = Long.parseLong(command.get(4));
            long epoch = Long.parseLong(command.get(5));
            String remoteMasterId = command.get(6);
            if (nodeId.isBlank() || port < 1 || port > 65_535 || offset < -1 || epoch < 0) {
                throw new IllegalArgumentException("invalid gossip fields");
            }
            String host = remoteHost(context, command.get(1));
            PeerNode peer = new PeerNode(nodeId, host, port, role, remoteMasterId, offset, epoch,
                    System.currentTimeMillis(), HealthState.ONLINE);
            peers.put(nodeId, peer);
            peers.entrySet().removeIf(entry -> !entry.getKey().equals(nodeId)
                    && entry.getValue().port() == port
                    && entry.getValue().nodeId().equals(entry.getKey()));
            currentEpoch = Math.max(currentEpoch, epoch);
            if (command.size() == 8) mergePeerSummary(command.get(7));
            String upstream = replicationManager.upstreamNodeAddress();
            if (replicationManager.getRole() == ReplicationManager.Role.REPLICA
                    && upstream != null && sameAddress(upstream, host, port)) {
                masterNodeId = nodeId;
            }
            checkForLeaderChange();
            return RespEncoder.simpleString(context.alloc(), "OK");
        } catch (IllegalArgumentException exception) {
            return RespEncoder.error(context.alloc(), "ERR invalid GOSSIP payload");
        }
    }

    public io.netty.buffer.ByteBuf handleVoteRequest(ChannelHandlerContext context, List<String> command) {
        if (command.size() != 4) return RespEncoder.error(context.alloc(), "ERR invalid VOTE_REQ payload");
        try {
            long epoch = Long.parseLong(command.get(1));
            String candidateId = command.get(2);
            long candidateOffset = Long.parseLong(command.get(3));
            if (epoch < 1 || candidateOffset < -1) return RespEncoder.error(context.alloc(), "ERR invalid vote");
            PeerNode candidate = peers.get(candidateId);
            long localOffset = currentReplicationOffset();
            if (candidate == null || candidate.role() != ReplicationManager.Role.REPLICA
                    || candidate.healthState() != HealthState.ONLINE || candidateOffset < localOffset
                    || (lastVotedEpoch == epoch && !candidateId.equals(votedFor))
                    || epoch < currentEpoch) {
                return RespEncoder.error(context.alloc(), "ERR vote rejected");
            }
            lastVotedEpoch = epoch;
            currentEpoch = epoch;
            votedFor = candidateId;
            return RespEncoder.simpleString(context.alloc(), "VOTE_ACK " + epoch + " " + selfId);
        } catch (NumberFormatException exception) {
            return RespEncoder.error(context.alloc(), "ERR invalid vote");
        }
    }

    private void tickSafely() {
        if (closed.get()) return;
        try {
            tick();
        } catch (RuntimeException exception) {
            System.err.println("Cluster gossip tick failed: " + exception.getMessage());
        }
    }

    private void tick() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, PeerNode> entry : peers.entrySet()) {
            PeerNode peer = entry.getValue();
            long age = now - peer.lastSeenMs();
            HealthState state = age >= failTimeoutMs ? HealthState.FAIL
                    : age >= failTimeoutMs / 2 ? HealthState.PFAIL : peer.healthState();
            if (state != peer.healthState()) peers.replace(entry.getKey(), peer, peer.withHealth(state));
        }

        List<PeerNode> targets = peers.values().stream()
                .filter(peer -> peer.healthState() != HealthState.FAIL)
                .sorted(Comparator.comparing(PeerNode::nodeId))
                .limit(3)
                .toList();
        String summary = peerSummary();
        for (PeerNode peer : targets) {
            String[] command = {"GOSSIP", selfId, Integer.toString(selfPort),
                    replicationManager.getRole().name(), Long.toString(currentReplicationOffset()),
                    Long.toString(currentEpoch), masterNodeId, summary};
            send(peer.host(), peer.port(), command, response -> {
                if (response.equals("+OK")) markSeen(peer.nodeId());
            });
        }
        checkForLeaderChange();
    }

    private void checkForLeaderChange() {
        if (replicationManager.getRole() != ReplicationManager.Role.REPLICA) return;
        String upstreamAddress = replicationManager.upstreamNodeAddress();
        PeerNode master = peers.values().stream()
                .filter(peer -> peer.role() == ReplicationManager.Role.MASTER
                        && (peer.nodeId().equals(masterNodeId)
                        || (upstreamAddress != null && (peer.host() + ":" + peer.port()).equalsIgnoreCase(upstreamAddress))))
                .findFirst().orElse(null);
        if (master != null && master.healthState() != HealthState.FAIL) return;
        if (master == null) return;

        PeerNode electedMaster = peers.values().stream()
                .filter(peer -> peer.role() == ReplicationManager.Role.MASTER
                        && peer.healthState() == HealthState.ONLINE
                        && !peer.nodeId().equals(masterNodeId))
                .max(Comparator.comparingLong(PeerNode::epoch)
                        .thenComparingLong(PeerNode::replicationOffset))
                .orElse(null);
        if (electedMaster != null) {
            masterNodeId = electedMaster.nodeId();
            replicationManager.replicateOf(electedMaster.host(), electedMaster.port());
            return;
        }

        if (master == null || master.healthState() != HealthState.FAIL) return;
        long now = System.currentTimeMillis();
        if (electionEpoch >= 0 && electionVotes.containsKey(electionEpoch)
                && now - electionStartedMs < Math.max(1_000, failTimeoutMs * 2)) return;
        if (!selfId.equals(bestReplicaCandidate())) return;
        if (electionEpoch >= 0) electionVotes.remove(electionEpoch);
        long epoch = ++currentEpoch;
        electionEpoch = epoch;
        electionStartedMs = now;
        Set<String> votes = ConcurrentHashMap.newKeySet();
        votes.add(selfId);
        electionVotes.put(epoch, votes);
        for (PeerNode peer : peers.values()) {
            if (peer.healthState() != HealthState.ONLINE || peer.nodeId().equals(selfId)) continue;
            send(peer.host(), peer.port(), new String[]{"VOTE_REQ", Long.toString(epoch),
                    selfId, Long.toString(currentReplicationOffset())}, response -> {
                if (response.startsWith("+VOTE_ACK " + epoch + " ")) {
                    String voterId = response.substring(("+VOTE_ACK " + epoch + " ").length()).trim();
                    votes.add(voterId);
                    if (votes.size() >= quorumSize()) promote(epoch);
                }
            });
        }
        if (votes.size() >= quorumSize()) promote(epoch);
    }

    private void promote(long epoch) {
        if (currentEpoch != epoch || replicationManager.getRole() != ReplicationManager.Role.REPLICA) return;
        replicationManager.promoteToMaster();
        masterNodeId = selfId;
        electionVotes.remove(epoch);
        electionEpoch = -1;
        electionStartedMs = 0;
    }

    private int quorumSize() {
        long knownNodes = peers.values().stream()
                .filter(peer -> peer.port() != selfPort)
                .map(peer -> peer.host() + ":" + peer.port())
                .distinct()
                .count();
        return (int) ((knownNodes + 1) / 2 + 1);
    }

    private String bestReplicaCandidate() {
        String candidateId = selfId;
        long candidateOffset = currentReplicationOffset();
        for (PeerNode peer : peers.values()) {
            if (peer.role() != ReplicationManager.Role.REPLICA || peer.healthState() != HealthState.ONLINE) continue;
            if (peer.replicationOffset() > candidateOffset
                    || (peer.replicationOffset() == candidateOffset && peer.nodeId().compareTo(candidateId) < 0)) {
                candidateId = peer.nodeId();
                candidateOffset = peer.replicationOffset();
            }
        }
        return candidateId;
    }

    private long currentReplicationOffset() {
        return replicationManager.getRole() == ReplicationManager.Role.MASTER
                ? replicationManager.masterOffset() : replicationManager.replicationOffset();
    }

    private String peerSummary() {
        return peers.values().stream().limit(8)
                .map(peer -> String.join("@", peer.nodeId(), peer.host(), Integer.toString(peer.port()),
                        peer.role().name(), peer.masterNodeId(), Long.toString(peer.replicationOffset()),
                        Long.toString(peer.epoch())))
                .reduce((left, right) -> left + ";" + right).orElse("-");
    }

    private void mergePeerSummary(String summary) {
        if (summary.equals("-") || summary.isBlank()) return;
        for (String item : summary.split(";")) {
            String[] fields = item.split("@", -1);
            if (fields.length != 7) throw new IllegalArgumentException("invalid peer summary");
            String nodeId = fields[0];
            String host = fields[1];
            int port = Integer.parseInt(fields[2]);
            ReplicationManager.Role role = ReplicationManager.Role.valueOf(fields[3]);
            long offset = Long.parseLong(fields[5]);
            long epoch = Long.parseLong(fields[6]);
            if (nodeId.isBlank() || host.isBlank() || port < 1 || port > 65_535 || offset < -1 || epoch < 0) {
                throw new IllegalArgumentException("invalid peer summary fields");
            }
            if (port == selfPort) continue;
            boolean knownEndpoint = peers.values().stream()
                    .anyMatch(peer -> peer.port() == port && peer.lastSeenMs() > 0
                            && !peer.nodeId().equals(peer.host() + ":" + peer.port()));
            if (knownEndpoint) continue;
            peers.compute(nodeId, (key, previous) -> previous != null && previous.lastSeenMs() > 0
                    ? previous : new PeerNode(nodeId, host, port, role, fields[4], offset, epoch,
                    0, HealthState.PFAIL));
        }
    }

    private void markSeen(String nodeId) {
        peers.computeIfPresent(nodeId, (key, peer) -> peer.seenNow());
    }

    private void addPeerAddress(String address) {
        int separator = address.lastIndexOf(':');
        if (separator <= 0 || separator == address.length() - 1) {
            throw new IllegalArgumentException("seed must be host:port: " + address);
        }
        addPeer(address.substring(0, separator), Integer.parseInt(address.substring(separator + 1)));
    }

    private static boolean sameAddress(String address, String host, int port) {
        int separator = address.lastIndexOf(':');
        if (separator <= 0) return false;
        try {
            return Integer.parseInt(address.substring(separator + 1)) == port
                    && java.net.InetAddress.getByName(address.substring(0, separator))
                    .equals(java.net.InetAddress.getByName(host));
        } catch (java.net.UnknownHostException | NumberFormatException exception) {
            return address.substring(0, separator).equalsIgnoreCase(host)
                    && address.substring(separator + 1).equals(Integer.toString(port));
        }
    }

    private static String remoteHost(ChannelHandlerContext context, String nodeId) {
        if (context.channel().remoteAddress() instanceof InetSocketAddress address
                && address.getAddress() != null) return address.getAddress().getHostAddress();
        return nodeId;
    }

    private void send(String host, int port, String[] command, java.util.function.Consumer<String> responseConsumer) {
        Bootstrap bootstrap = new Bootstrap()
                .group(clientGroup)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 1_000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                                .addLast(new ReplicationProtocolDecoder())
                                .addLast(new SimpleChannelInboundHandler<Object>() {
                                    @Override
                                    public void channelActive(ChannelHandlerContext context) {
                                        context.writeAndFlush(RespEncoder.array(context.alloc(), List.of(command)));
                                    }

                                    @Override
                                    protected void channelRead0(ChannelHandlerContext context, Object message) {
                                        if (message instanceof String response) responseConsumer.accept(response);
                                        context.close();
                                    }

                                    @Override
                                    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                                        context.close();
                                    }
                                });
                    }
                });
        bootstrap.connect(host, port).addListener(result -> {
            if (!result.isSuccess()) return;
        });
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        scheduler.shutdownNow();
        clientGroup.shutdownGracefully().syncUninterruptibly();
    }
}
