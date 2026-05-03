package com.raft.factory;

import com.raft.core.*;
import com.raft.kv.KVStateMachine;
import com.raft.network.NetworkSimulator;
import com.raft.persistence.PersistenceManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public class RaftNodeFactory {
    private static final Logger logger = LoggerFactory.getLogger(RaftNodeFactory.class);
    
    private final String dataDir;
    private final NetworkSimulator networkSimulator;
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    
    public RaftNodeFactory(String dataDir) {
        this.dataDir = dataDir;
        this.networkSimulator = new NetworkSimulator();
    }
    
    public RaftNodeFactory(String dataDir, double packetLossRate, double packetDelayRate, 
                            int maxDelayMs, double reorderRate) {
        this.dataDir = dataDir;
        this.networkSimulator = new NetworkSimulator(packetLossRate, packetDelayRate, maxDelayMs, reorderRate);
    }
    
    public RaftNode createNode(String nodeId, Set<String> peerIds) {
        RaftConfig config = new RaftConfig(nodeId, peerIds);
        config.setDataDir(dataDir);
        config.setNodeId(nodeId);
        
        Set<String> allPeers = new HashSet<>(peerIds);
        allPeers.add(nodeId);
        config.setPeers(allPeers);
        
        LogManager logManager = new MemoryLogManager();
        StateMachine stateMachine = new KVStateMachine();
        PersistenceManager persistenceManager = new PersistenceManager(dataDir, nodeId);
        
        RaftNode node = new RaftNode(config, logManager, stateMachine, persistenceManager, networkSimulator);
        nodes.put(nodeId, node);
        
        logger.info("Created Raft node: {}", nodeId);
        return node;
    }
    
    public void startAllNodes() {
        for (RaftNode node : nodes.values()) {
            node.start();
        }
        logger.info("Started all {} nodes", nodes.size());
    }
    
    public void stopAllNodes() {
        for (RaftNode node : nodes.values()) {
            node.stop();
        }
        networkSimulator.stop();
        logger.info("Stopped all nodes");
    }
    
    public void startNode(String nodeId) {
        RaftNode node = nodes.get(nodeId);
        if (node != null) {
            node.start();
            logger.info("Started node: {}", nodeId);
        }
    }
    
    public void stopNode(String nodeId) {
        RaftNode node = nodes.get(nodeId);
        if (node != null) {
            node.stop();
            logger.info("Stopped node: {}", nodeId);
        }
    }
    
    public Map<String, RaftNode> getNodes() {
        return nodes;
    }
    
    public RaftNode getNode(String nodeId) {
        return nodes.get(nodeId);
    }
    
    public NetworkSimulator getNetworkSimulator() {
        return networkSimulator;
    }
    
    public Set<String> getAllNodeIds() {
        return new HashSet<>(nodes.keySet());
    }
    
    public String findLeader() {
        for (RaftNode node : nodes.values()) {
            if (node.getRole() == Role.LEADER) {
                return node.getNodeId();
            }
        }
        return null;
    }
    
    public int getLeaderCount() {
        int count = 0;
        for (RaftNode node : nodes.values()) {
            if (node.getRole() == Role.LEADER) {
                count++;
            }
        }
        return count;
    }
    
    public void waitForLeader(long timeoutMs) {
        long endTime = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < endTime) {
            if (findLeader() != null && getLeaderCount() == 1) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
    
    public void printStatus() {
        logger.info("=== Cluster Status ===");
        for (RaftNode node : nodes.values()) {
            logger.info("Node {}: role={}, term={}, commitIndex={}, lastApplied={}, lastLogIndex={}",
                    node.getNodeId(), node.getRole(), node.getCurrentTerm(),
                    node.getCommitIndex(), node.getLastApplied(), node.getLastLogIndex());
        }
    }
}
