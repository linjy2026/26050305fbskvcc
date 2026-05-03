package com.raft.network;

import com.raft.core.RaftNode;
import com.raft.core.RaftConfig;
import com.raft.core.rpc.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class NetworkSimulator {
    private static final Logger logger = LoggerFactory.getLogger(NetworkSimulator.class);
    
    private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(5);
    private final Random random = new Random();
    
    private double packetLossRate = 0.0;
    private double packetDelayRate = 0.0;
    private int maxDelayMs = 100;
    private double reorderRate = 0.0;
    
    private final Map<String, BlockingQueue<DelayedMessage>> messageQueues = new ConcurrentHashMap<>();
    private final AtomicInteger messageIdCounter = new AtomicInteger(0);
    
    public NetworkSimulator() {
    }
    
    public NetworkSimulator(double packetLossRate, double packetDelayRate, int maxDelayMs, double reorderRate) {
        this.packetLossRate = packetLossRate;
        this.packetDelayRate = packetDelayRate;
        this.maxDelayMs = maxDelayMs;
        this.reorderRate = reorderRate;
    }
    
    public void registerNode(RaftNode node) {
        nodes.put(node.getNodeId(), node);
        messageQueues.put(node.getNodeId(), new LinkedBlockingQueue<>());
        startMessageProcessor(node.getNodeId());
        logger.info("Registered node: {}", node.getNodeId());
    }
    
    public void unregisterNode(String nodeId) {
        nodes.remove(nodeId);
        messageQueues.remove(nodeId);
        logger.info("Unregistered node: {}", nodeId);
    }
    
    private void startMessageProcessor(String nodeId) {
        scheduler.execute(() -> {
            BlockingQueue<DelayedMessage> queue = messageQueues.get(nodeId);
            if (queue == null) return;
            
            while (nodes.containsKey(nodeId)) {
                try {
                    DelayedMessage msg = queue.poll(100, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        long now = System.currentTimeMillis();
                        if (msg.deliverTime > now) {
                            queue.put(msg);
                            Thread.sleep(10);
                            continue;
                        }
                        deliverMessage(msg);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
    }
    
    private void deliverMessage(DelayedMessage msg) {
        RaftNode receiver = nodes.get(msg.toNode);
        if (receiver == null) {
            logger.debug("Receiver {} not found, dropping message", msg.toNode);
            return;
        }
        
        try {
            switch (msg.type) {
                case VOTE_REQUEST:
                    VoteRequest voteReq = (VoteRequest) msg.payload;
                    VoteResponse voteResp = receiver.handleVoteRequest(voteReq);
                    sendVoteResponse(msg.toNode, msg.fromNode, voteResp);
                    break;
                    
                case VOTE_RESPONSE:
                    VoteResponse voteResp2 = (VoteResponse) msg.payload;
                    receiver.handleVoteResponse(voteResp2, msg.fromNode);
                    break;
                    
                case APPEND_ENTRIES_REQUEST:
                    AppendEntriesRequest appendReq = (AppendEntriesRequest) msg.payload;
                    AppendEntriesResponse appendResp = receiver.handleAppendEntriesRequest(appendReq);
                    sendAppendEntriesResponse(msg.toNode, msg.fromNode, appendResp, appendReq);
                    break;
                    
                case APPEND_ENTRIES_RESPONSE:
                    AppendEntriesResponse appendResp2 = (AppendEntriesResponse) msg.payload;
                    AppendEntriesRequest originalReq = (AppendEntriesRequest) msg.originalRequest;
                    receiver.handleAppendEntriesResponse(appendResp2, msg.fromNode, originalReq);
                    break;
                    
                case INSTALL_SNAPSHOT_REQUEST:
                    InstallSnapshotRequest snapReq = (InstallSnapshotRequest) msg.payload;
                    InstallSnapshotResponse snapResp = receiver.handleInstallSnapshotRequest(snapReq);
                    sendInstallSnapshotResponse(msg.toNode, msg.fromNode, snapResp);
                    break;
                    
                case INSTALL_SNAPSHOT_RESPONSE:
                    InstallSnapshotResponse snapResp2 = (InstallSnapshotResponse) msg.payload;
                    receiver.handleInstallSnapshotResponse(snapResp2, msg.fromNode);
                    break;
                    
                case PRE_VOTE_REQUEST:
                    PreVoteRequest preVoteReq = (PreVoteRequest) msg.payload;
                    PreVoteResponse preVoteResp = receiver.handlePreVoteRequest(preVoteReq);
                    sendPreVoteResponse(msg.toNode, msg.fromNode, preVoteResp);
                    break;
                    
                case PRE_VOTE_RESPONSE:
                    PreVoteResponse preVoteResp2 = (PreVoteResponse) msg.payload;
                    receiver.handlePreVoteResponse(preVoteResp2, msg.fromNode);
                    break;
            }
        } catch (Exception e) {
            logger.error("Error delivering message to {}: {}", msg.toNode, e.getMessage());
        }
    }
    
    public void sendVoteRequest(String from, String to, VoteRequest request) {
        queueMessage(from, to, MessageType.VOTE_REQUEST, request, null);
    }
    
    public void sendVoteResponse(String from, String to, VoteResponse response) {
        queueMessage(from, to, MessageType.VOTE_RESPONSE, response, null);
    }
    
    public void sendAppendEntriesRequest(String from, String to, AppendEntriesRequest request) {
        queueMessage(from, to, MessageType.APPEND_ENTRIES_REQUEST, request, null);
    }
    
    public void sendAppendEntriesResponse(String from, String to, AppendEntriesResponse response, AppendEntriesRequest originalRequest) {
        queueMessage(from, to, MessageType.APPEND_ENTRIES_RESPONSE, response, originalRequest);
    }
    
    public void sendInstallSnapshotRequest(String from, String to, InstallSnapshotRequest request) {
        queueMessage(from, to, MessageType.INSTALL_SNAPSHOT_REQUEST, request, null);
    }
    
    public void sendInstallSnapshotResponse(String from, String to, InstallSnapshotResponse response) {
        queueMessage(from, to, MessageType.INSTALL_SNAPSHOT_RESPONSE, response, null);
    }
    
    public void sendPreVoteRequest(String from, String to, PreVoteRequest request) {
        queueMessage(from, to, MessageType.PRE_VOTE_REQUEST, request, null);
    }
    
    public void sendPreVoteResponse(String from, String to, PreVoteResponse response) {
        queueMessage(from, to, MessageType.PRE_VOTE_RESPONSE, response, null);
    }
    
    private void queueMessage(String from, String to, MessageType type, Object payload, Object originalRequest) {
        if (!nodes.containsKey(to)) {
            logger.debug("Target node {} not registered, dropping message", to);
            return;
        }
        
        if (shouldDrop()) {
            logger.debug("Dropping {} message from {} to {}", type, from, to);
            return;
        }
        
        long delayMs = 0;
        if (shouldDelay()) {
            delayMs = random.nextInt(maxDelayMs);
            logger.debug("Delaying {} message from {} to {} by {}ms", type, from, to, delayMs);
        }
        
        if (shouldReorder()) {
            delayMs += maxDelayMs / 2;
            logger.debug("Reordering {} message from {} to {}", type, from, to);
        }
        
        DelayedMessage msg = new DelayedMessage();
        msg.id = messageIdCounter.incrementAndGet();
        msg.fromNode = from;
        msg.toNode = to;
        msg.type = type;
        msg.payload = payload;
        msg.originalRequest = originalRequest;
        msg.deliverTime = System.currentTimeMillis() + delayMs;
        
        BlockingQueue<DelayedMessage> queue = messageQueues.get(to);
        if (queue != null) {
            try {
                queue.put(msg);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Message queue interrupted for node {}", to);
            }
        }
    }
    
    private boolean shouldDrop() {
        return packetLossRate > 0 && random.nextDouble() < packetLossRate;
    }
    
    private boolean shouldDelay() {
        return packetDelayRate > 0 && random.nextDouble() < packetDelayRate;
    }
    
    private boolean shouldReorder() {
        return reorderRate > 0 && random.nextDouble() < reorderRate;
    }
    
    public void setPacketLossRate(double rate) {
        this.packetLossRate = rate;
    }
    
    public void setPacketDelayRate(double rate) {
        this.packetDelayRate = rate;
    }
    
    public void setMaxDelayMs(int maxDelayMs) {
        this.maxDelayMs = maxDelayMs;
    }
    
    public void setReorderRate(double reorderRate) {
        this.reorderRate = reorderRate;
    }
    
    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
    
    private enum MessageType {
        VOTE_REQUEST,
        VOTE_RESPONSE,
        APPEND_ENTRIES_REQUEST,
        APPEND_ENTRIES_RESPONSE,
        INSTALL_SNAPSHOT_REQUEST,
        INSTALL_SNAPSHOT_RESPONSE,
        PRE_VOTE_REQUEST,
        PRE_VOTE_RESPONSE
    }
    
    private static class DelayedMessage {
        int id;
        String fromNode;
        String toNode;
        MessageType type;
        Object payload;
        Object originalRequest;
        long deliverTime;
    }
}
