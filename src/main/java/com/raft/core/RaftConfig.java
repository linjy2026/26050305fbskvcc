package com.raft.core;

import java.util.HashSet;
import java.util.Set;

public class RaftConfig {
    private String nodeId;
    private Set<String> peers;
    private int electionTimeoutMin = 150;
    private int electionTimeoutMax = 300;
    private int heartbeatInterval = 50;
    private int snapshotThreshold = 1000;
    private String dataDir;
    private double packetLossRate = 0.0;
    private double packetDelayRate = 0.0;
    private int maxDelayMs = 100;
    private int maxLogSize = 10000;
    private int logCatchupBatchSize = 100;
    
    public RaftConfig() {
        this.peers = new HashSet<>();
    }
    
    public RaftConfig(String nodeId, Set<String> peers) {
        this.nodeId = nodeId;
        this.peers = peers != null ? new HashSet<>(peers) : new HashSet<>();
    }
    
    public String getNodeId() {
        return nodeId;
    }
    
    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }
    
    public Set<String> getPeers() {
        return peers;
    }
    
    public void setPeers(Set<String> peers) {
        this.peers = peers;
    }
    
    public void addPeer(String peerId) {
        this.peers.add(peerId);
    }
    
    public void removePeer(String peerId) {
        this.peers.remove(peerId);
    }
    
    public int getElectionTimeoutMin() {
        return electionTimeoutMin;
    }
    
    public void setElectionTimeoutMin(int electionTimeoutMin) {
        this.electionTimeoutMin = electionTimeoutMin;
    }
    
    public int getElectionTimeoutMax() {
        return electionTimeoutMax;
    }
    
    public void setElectionTimeoutMax(int electionTimeoutMax) {
        this.electionTimeoutMax = electionTimeoutMax;
    }
    
    public int getHeartbeatInterval() {
        return heartbeatInterval;
    }
    
    public void setHeartbeatInterval(int heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }
    
    public int getSnapshotThreshold() {
        return snapshotThreshold;
    }
    
    public void setSnapshotThreshold(int snapshotThreshold) {
        this.snapshotThreshold = snapshotThreshold;
    }
    
    public String getDataDir() {
        return dataDir;
    }
    
    public void setDataDir(String dataDir) {
        this.dataDir = dataDir;
    }
    
    public double getPacketLossRate() {
        return packetLossRate;
    }
    
    public void setPacketLossRate(double packetLossRate) {
        this.packetLossRate = packetLossRate;
    }
    
    public double getPacketDelayRate() {
        return packetDelayRate;
    }
    
    public void setPacketDelayRate(double packetDelayRate) {
        this.packetDelayRate = packetDelayRate;
    }
    
    public int getMaxDelayMs() {
        return maxDelayMs;
    }
    
    public void setMaxDelayMs(int maxDelayMs) {
        this.maxDelayMs = maxDelayMs;
    }
    
    public int getMaxLogSize() {
        return maxLogSize;
    }
    
    public void setMaxLogSize(int maxLogSize) {
        this.maxLogSize = maxLogSize;
    }
    
    public int getLogCatchupBatchSize() {
        return logCatchupBatchSize;
    }
    
    public void setLogCatchupBatchSize(int logCatchupBatchSize) {
        this.logCatchupBatchSize = logCatchupBatchSize;
    }
}
