package com.raft.core;

import com.raft.core.rpc.*;
import com.raft.network.NetworkSimulator;
import com.raft.persistence.PersistenceManager;
import com.raft.kv.KVCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class RaftNode {
    private static final Logger logger = LoggerFactory.getLogger(RaftNode.class);
    
    private final RaftConfig config;
    private final String nodeId;
    
    private Role role = Role.FOLLOWER;
    private String leaderId;
    private final AtomicLong currentTerm = new AtomicLong(0);
    private volatile String votedFor;
    
    private final LogManager logManager;
    private final StateMachine stateMachine;
    private final PersistenceManager persistenceManager;
    private final NetworkSimulator networkSimulator;
    
    private final AtomicLong commitIndex = new AtomicLong(0);
    private final AtomicLong lastApplied = new AtomicLong(0);
    
    private final Map<String, Long> nextIndex = new ConcurrentHashMap<>();
    private final Map<String, Long> matchIndex = new ConcurrentHashMap<>();
    
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(3);
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;
    private ScheduledFuture<?> applyTimer;
    
    private final Random random = new Random();
    private final AtomicBoolean running = new AtomicBoolean(false);
    
    private volatile Configuration currentConfig;
    private volatile Configuration nextConfig;
    private boolean jointConsensus = false;
    
    private final Map<Long, CompletableFuture<ClientResponse>> pendingRequests = new ConcurrentHashMap<>();
    private final Map<String, ClientSession> sessions = new ConcurrentHashMap<>();
    
    private long lastSnapshotIndex = 0;
    private long lastSnapshotTerm = 0;
    
    public RaftNode(RaftConfig config, LogManager logManager, StateMachine stateMachine,
                    PersistenceManager persistenceManager, NetworkSimulator networkSimulator) {
        this.config = config;
        this.nodeId = config.getNodeId();
        this.logManager = logManager;
        this.stateMachine = stateMachine;
        this.persistenceManager = persistenceManager;
        this.networkSimulator = networkSimulator;
        
        this.currentConfig = new Configuration(config.getPeers());
        initializePeerState();
    }
    
    private void initializePeerState() {
        long lastIndex = logManager.getLastLogIndex();
        for (String peer : currentConfig.getPeers()) {
            if (!peer.equals(nodeId)) {
                nextIndex.put(peer, lastIndex + 1);
                matchIndex.put(peer, 0L);
            }
        }
    }
    
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting Raft node: {}", nodeId);
            
            loadState();
            resetElectionTimer();
            
            applyTimer = scheduler.scheduleWithFixedDelay(this::applyCommittedEntries, 
                    10, 10, TimeUnit.MILLISECONDS);
            
            networkSimulator.registerNode(this);
            logger.info("Raft node {} started, term={}, role={}", nodeId, currentTerm.get(), role);
        }
    }
    
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping Raft node: {}", nodeId);
            
            if (electionTimer != null) electionTimer.cancel(false);
            if (heartbeatTimer != null) heartbeatTimer.cancel(false);
            if (applyTimer != null) applyTimer.cancel(false);
            
            scheduler.shutdown();
            saveState();
            
            logger.info("Raft node {} stopped", nodeId);
        }
    }
    
    private void loadState() {
        lock.writeLock().lock();
        try {
            long savedTerm = persistenceManager.loadTerm();
            String savedVotedFor = persistenceManager.loadVotedFor();
            
            if (savedTerm > currentTerm.get()) {
                currentTerm.set(savedTerm);
                votedFor = savedVotedFor;
            }
            
            long snapshotIndex = persistenceManager.loadSnapshotLastIndex();
            if (snapshotIndex > 0) {
                lastSnapshotIndex = snapshotIndex;
                lastSnapshotTerm = persistenceManager.loadSnapshotLastTerm();
                
                byte[] snapshotData = persistenceManager.loadSnapshotData();
                if (snapshotData != null) {
                    stateMachine.applySnapshot(snapshotData);
                    commitIndex.set(Math.max(commitIndex.get(), lastSnapshotIndex));
                    lastApplied.set(Math.max(lastApplied.get(), lastSnapshotIndex));
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void saveState() {
        persistenceManager.saveTerm(currentTerm.get());
        persistenceManager.saveVotedFor(votedFor);
    }
    
    private void resetElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }
        
        int timeout = config.getElectionTimeoutMin() + 
                      random.nextInt(config.getElectionTimeoutMax() - config.getElectionTimeoutMin());
        
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
    }
    
    private void startElection() {
        if (!running.get()) return;
        
        lock.writeLock().lock();
        try {
            if (role == Role.LEADER) return;
            
            long newTerm = currentTerm.incrementAndGet();
            role = Role.CANDIDATE;
            votedFor = nodeId;
            leaderId = null;
            
            logger.info("Node {} starting election for term {}", nodeId, newTerm);
            
            saveState();
            
            Set<String> voters = currentConfig.getPeers();
            if (jointConsensus && nextConfig != null) {
                voters = new HashSet<>(voters);
                voters.addAll(nextConfig.getPeers());
            }
            
            int totalVoters = voters.size();
            int votesNeeded = totalVoters / 2 + 1;
            
            final AtomicLong votesReceived = new AtomicLong(1);
            final AtomicBoolean elected = new AtomicBoolean(false);
            
            long lastLogIndex = logManager.getLastLogIndex();
            long lastLogTerm = logManager.getLastLogTerm();
            
            for (String peer : voters) {
                if (peer.equals(nodeId)) continue;
                
                final String peerId = peer;
                scheduler.execute(() -> {
                    VoteRequest request = new VoteRequest(newTerm, nodeId, lastLogIndex, lastLogTerm);
                    networkSimulator.sendVoteRequest(nodeId, peerId, request);
                });
            }
            
            scheduler.schedule(() -> {
                if (role == Role.CANDIDATE && currentTerm.get() == newTerm) {
                    if (!elected.get()) {
                        logger.info("Node {} election timeout, term={}", nodeId, newTerm);
                        becomeFollower(newTerm, null);
                    }
                }
            }, config.getElectionTimeoutMax() + 50, TimeUnit.MILLISECONDS);
            
        } finally {
            lock.writeLock().unlock();
            resetElectionTimer();
        }
    }
    
    public VoteResponse handleVoteRequest(VoteRequest request) {
        lock.writeLock().lock();
        try {
            long term = request.getTerm();
            String candidateId = request.getCandidateId();
            
            logger.debug("Node {} received VoteRequest from {} for term {}", nodeId, candidateId, term);
            
            if (term < currentTerm.get()) {
                return new VoteResponse(currentTerm.get(), false);
            }
            
            if (term > currentTerm.get()) {
                becomeFollower(term, null);
            }
            
            boolean canVote = false;
            if (votedFor == null || votedFor.equals(candidateId)) {
                long lastLogIndex = logManager.getLastLogIndex();
                long lastLogTerm = logManager.getLastLogTerm();
                
                boolean candidateLogUpToDate = false;
                if (request.getLastLogTerm() > lastLogTerm) {
                    candidateLogUpToDate = true;
                } else if (request.getLastLogTerm() == lastLogTerm) {
                    candidateLogUpToDate = request.getLastLogIndex() >= lastLogIndex;
                }
                
                if (candidateLogUpToDate) {
                    canVote = true;
                    votedFor = candidateId;
                    saveState();
                    logger.info("Node {} voted for {} in term {}", nodeId, candidateId, term);
                }
            }
            
            return new VoteResponse(currentTerm.get(), canVote);
            
        } finally {
            lock.writeLock().unlock();
            if (role != Role.LEADER) {
                resetElectionTimer();
            }
        }
    }
    
    public void handleVoteResponse(VoteResponse response, String from) {
        lock.writeLock().lock();
        try {
            if (role != Role.CANDIDATE) return;
            
            long term = response.getTerm();
            
            if (term > currentTerm.get()) {
                becomeFollower(term, null);
                return;
            }
            
            if (term < currentTerm.get()) return;
            
            if (response.isVoteGranted()) {
                logger.info("Node {} received vote from {} for term {}", nodeId, from, currentTerm.get());
                
                Set<String> voters = currentConfig.getPeers();
                if (jointConsensus && nextConfig != null) {
                    voters = new HashSet<>(voters);
                    voters.addAll(nextConfig.getPeers());
                }
                
                int totalVoters = voters.size();
                int votesNeeded = totalVoters / 2 + 1;
                
                int votesReceived = 1;
                for (String peer : voters) {
                    if (peer.equals(nodeId)) continue;
                    CompletableFuture<VoteResponse> future = new CompletableFuture<>();
                    future.complete(response);
                }
                
                becomeLeader();
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void becomeFollower(long term, String newLeaderId) {
        lock.writeLock().lock();
        try {
            currentTerm.set(term);
            role = Role.FOLLOWER;
            leaderId = newLeaderId;
            votedFor = null;
            
            if (heartbeatTimer != null) {
                heartbeatTimer.cancel(false);
                heartbeatTimer = null;
            }
            
            saveState();
            logger.info("Node {} became FOLLOWER, term={}, leader={}", nodeId, term, newLeaderId);
            
        } finally {
            lock.writeLock().unlock();
            resetElectionTimer();
        }
    }
    
    private void becomeLeader() {
        lock.writeLock().lock();
        try {
            role = Role.LEADER;
            leaderId = nodeId;
            
            long lastIndex = logManager.getLastLogIndex();
            for (String peer : currentConfig.getPeers()) {
                if (!peer.equals(nodeId)) {
                    nextIndex.put(peer, lastIndex + 1);
                    matchIndex.put(peer, 0L);
                }
            }
            
            logger.info("Node {} became LEADER for term {}", nodeId, currentTerm.get());
            
            LogEntry nopEntry = new LogEntry(currentTerm.get(), lastIndex + 1, EntryType.NOP, new byte[0]);
            logManager.appendEntry(nopEntry);
            
            startHeartbeats();
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void startHeartbeats() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
        }
        
        heartbeatTimer = scheduler.scheduleWithFixedDelay(
            this::sendHeartbeats, 0, config.getHeartbeatInterval(), TimeUnit.MILLISECONDS);
    }
    
    private void sendHeartbeats() {
        if (!running.get() || role != Role.LEADER) return;
        
        lock.readLock().lock();
        try {
            Set<String> peers = currentConfig.getPeers();
            if (jointConsensus && nextConfig != null) {
                peers = new HashSet<>(peers);
                peers.addAll(nextConfig.getPeers());
            }
            
            for (String peer : peers) {
                if (peer.equals(nodeId)) continue;
                
                final String peerId = peer;
                scheduler.execute(() -> sendAppendEntries(peerId));
            }
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private void sendAppendEntries(String peerId) {
        lock.readLock().lock();
        try {
            long ni = nextIndex.getOrDefault(peerId, 1L);
            long lastSnapshotIdx = lastSnapshotIndex;
            
            if (ni <= lastSnapshotIdx) {
                sendInstallSnapshot(peerId);
                return;
            }
            
            long prevLogIndex = ni - 1;
            long prevLogTerm = 0;
            
            if (prevLogIndex > lastSnapshotIdx) {
                LogEntry prevEntry = logManager.getEntry(prevLogIndex);
                if (prevEntry != null) {
                    prevLogTerm = prevEntry.getTerm();
                } else if (prevLogIndex == lastSnapshotIdx) {
                    prevLogTerm = lastSnapshotTerm;
                }
            } else if (prevLogIndex == lastSnapshotIdx) {
                prevLogTerm = lastSnapshotTerm;
            }
            
            List<LogEntry> entries = new ArrayList<>();
            long lastIndex = logManager.getLastLogIndex();
            for (long i = ni; i <= lastIndex; i++) {
                LogEntry entry = logManager.getEntry(i);
                if (entry != null) {
                    entries.add(entry);
                }
            }
            
            List<LogEntryRpc> entryRpcs = new ArrayList<>();
            for (LogEntry e : entries) {
                entryRpcs.add(new LogEntryRpc(e));
            }
            
            AppendEntriesRequest request = new AppendEntriesRequest(
                currentTerm.get(), nodeId, prevLogIndex, prevLogTerm, entryRpcs, commitIndex.get()
            );
            
            networkSimulator.sendAppendEntriesRequest(nodeId, peerId, request);
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private void sendInstallSnapshot(String peerId) {
        lock.readLock().lock();
        try {
            byte[] snapshotData = persistenceManager.loadSnapshotData();
            if (snapshotData == null) {
                snapshotData = stateMachine.getSnapshot();
            }
            
            InstallSnapshotRequest request = new InstallSnapshotRequest(
                currentTerm.get(), nodeId, lastSnapshotIndex, lastSnapshotTerm,
                snapshotData, 0, true
            );
            
            logger.info("Node {} sending snapshot to {}, index={}", nodeId, peerId, lastSnapshotIndex);
            networkSimulator.sendInstallSnapshotRequest(nodeId, peerId, request);
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public AppendEntriesResponse handleAppendEntriesRequest(AppendEntriesRequest request) {
        lock.writeLock().lock();
        try {
            long term = request.getTerm();
            String leader = request.getLeaderId();
            
            logger.debug("Node {} received AppendEntries from {} term {}", nodeId, leader, term);
            
            if (term < currentTerm.get()) {
                return new AppendEntriesResponse(currentTerm.get(), false, 
                        logManager.getLastLogIndex(), logManager.getLastLogTerm());
            }
            
            if (term > currentTerm.get() || (role == Role.CANDIDATE && term == currentTerm.get())) {
                becomeFollower(term, leader);
            } else if (role == Role.FOLLOWER) {
                leaderId = leader;
            }
            
            long prevLogIndex = request.getPrevLogIndex();
            long prevLogTerm = request.getPrevLogTerm();
            
            if (prevLogIndex > 0) {
                if (prevLogIndex < lastSnapshotIndex) {
                    return new AppendEntriesResponse(currentTerm.get(), false,
                            logManager.getLastLogIndex(), logManager.getLastLogTerm());
                }
                
                if (prevLogIndex > logManager.getLastLogIndex()) {
                    return new AppendEntriesResponse(currentTerm.get(), false,
                            logManager.getLastLogIndex(), logManager.getLastLogTerm());
                }
                
                if (prevLogIndex == lastSnapshotIndex) {
                    if (prevLogTerm != lastSnapshotTerm) {
                        return new AppendEntriesResponse(currentTerm.get(), false,
                                logManager.getLastLogIndex(), logManager.getLastLogTerm());
                    }
                } else {
                    LogEntry prevEntry = logManager.getEntry(prevLogIndex);
                    if (prevEntry == null || prevEntry.getTerm() != prevLogTerm) {
                        return new AppendEntriesResponse(currentTerm.get(), false,
                                logManager.getLastLogIndex(), logManager.getLastLogTerm());
                    }
                }
            }
            
            if (request.getEntries() != null && !request.getEntries().isEmpty()) {
                for (LogEntryRpc entryRpc : request.getEntries()) {
                    LogEntry entry = entryRpc.toLogEntry();
                    long index = entry.getIndex();
                    
                    if (index < lastSnapshotIndex) {
                        continue;
                    }
                    
                    LogEntry existing = logManager.getEntry(index);
                    if (existing != null && existing.getTerm() != entry.getTerm()) {
                        logManager.truncateFrom(index);
                    }
                    
                    if (existing == null) {
                        logManager.appendEntry(entry);
                        logger.debug("Node {} appended entry: index={}, term={}", nodeId, index, entry.getTerm());
                    }
                }
            }
            
            if (request.getLeaderCommit() > commitIndex.get()) {
                long newCommitIndex = Math.min(request.getLeaderCommit(), logManager.getLastLogIndex());
                commitIndex.set(newCommitIndex);
                logger.debug("Node {} updated commitIndex to {}", nodeId, newCommitIndex);
            }
            
            return new AppendEntriesResponse(currentTerm.get(), true,
                    logManager.getLastLogIndex(), logManager.getLastLogTerm());
            
        } finally {
            lock.writeLock().unlock();
            resetElectionTimer();
        }
    }
    
    public void handleAppendEntriesResponse(AppendEntriesResponse response, String from, AppendEntriesRequest originalRequest) {
        lock.writeLock().lock();
        try {
            if (role != Role.LEADER) return;
            
            long term = response.getTerm();
            
            if (term > currentTerm.get()) {
                becomeFollower(term, null);
                return;
            }
            
            if (term < currentTerm.get()) return;
            
            long ni = nextIndex.getOrDefault(from, 1L);
            long mi = matchIndex.getOrDefault(from, 0L);
            
            if (response.isSuccess()) {
                if (originalRequest.getEntries() != null && !originalRequest.getEntries().isEmpty()) {
                    long lastEntryIndex = originalRequest.getEntries()
                            .get(originalRequest.getEntries().size() - 1).getIndex();
                    nextIndex.put(from, lastEntryIndex + 1);
                    matchIndex.put(from, lastEntryIndex);
                }
                
                updateCommitIndex();
                
            } else {
                long proposedNext = response.getLastLogIndex();
                
                while (proposedNext >= lastSnapshotIndex) {
                    if (proposedNext == lastSnapshotIndex) {
                        if (response.getLastLogTerm() == lastSnapshotTerm) {
                            nextIndex.put(from, proposedNext + 1);
                            break;
                        }
                    } else {
                        LogEntry entry = logManager.getEntry(proposedNext);
                        if (entry != null && entry.getTerm() == response.getLastLogTerm()) {
                            nextIndex.put(from, proposedNext + 1);
                            break;
                        }
                    }
                    proposedNext--;
                }
                
                if (proposedNext < lastSnapshotIndex) {
                    sendInstallSnapshot(from);
                }
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void updateCommitIndex() {
        long lastIndex = logManager.getLastLogIndex();
        
        for (long N = commitIndex.get() + 1; N <= lastIndex; N++) {
            LogEntry entry = logManager.getEntry(N);
            if (entry == null || entry.getTerm() != currentTerm.get()) {
                continue;
            }
            
            int matchCount = 1;
            Set<String> peers = currentConfig.getPeers();
            if (jointConsensus && nextConfig != null) {
                peers = new HashSet<>(peers);
                peers.addAll(nextConfig.getPeers());
            }
            
            for (String peer : peers) {
                if (peer.equals(nodeId)) continue;
                if (matchIndex.getOrDefault(peer, 0L) >= N) {
                    matchCount++;
                }
            }
            
            int total = peers.size();
            int majority = total / 2 + 1;
            
            if (matchCount >= majority) {
                commitIndex.set(N);
                logger.info("Node {} committed index {}", nodeId, N);
            }
        }
    }
    
    public InstallSnapshotResponse handleInstallSnapshotRequest(InstallSnapshotRequest request) {
        lock.writeLock().lock();
        try {
            long term = request.getTerm();
            String leader = request.getLeaderId();
            
            logger.info("Node {} received InstallSnapshot from {} term={}, index={}", 
                    nodeId, leader, term, request.getLastIncludedIndex());
            
            if (term < currentTerm.get()) {
                return new InstallSnapshotResponse(currentTerm.get(), lastSnapshotIndex);
            }
            
            if (term > currentTerm.get()) {
                becomeFollower(term, leader);
            } else if (role == Role.FOLLOWER) {
                leaderId = leader;
            }
            
            long snapshotIndex = request.getLastIncludedIndex();
            long snapshotTerm = request.getLastIncludedTerm();
            
            if (snapshotIndex <= commitIndex.get()) {
                return new InstallSnapshotResponse(currentTerm.get(), lastSnapshotIndex);
            }
            
            if (request.isDone()) {
                stateMachine.installSnapshot(request);
                
                lastSnapshotIndex = snapshotIndex;
                lastSnapshotTerm = snapshotTerm;
                
                logManager.truncateBefore(snapshotIndex + 1);
                
                commitIndex.set(Math.max(commitIndex.get(), snapshotIndex));
                lastApplied.set(Math.max(lastApplied.get(), snapshotIndex));
                
                persistenceManager.saveSnapshot(snapshotIndex, snapshotTerm, request.getData());
                
                logger.info("Node {} installed snapshot, index={}", nodeId, snapshotIndex);
            }
            
            return new InstallSnapshotResponse(currentTerm.get(), snapshotIndex);
            
        } finally {
            lock.writeLock().unlock();
            resetElectionTimer();
        }
    }
    
    public void handleInstallSnapshotResponse(InstallSnapshotResponse response, String from) {
        lock.writeLock().lock();
        try {
            if (role != Role.LEADER) return;
            
            if (response.getTerm() > currentTerm.get()) {
                becomeFollower(response.getTerm(), null);
                return;
            }
            
            nextIndex.put(from, response.getLastIncludedIndex() + 1);
            matchIndex.put(from, response.getLastIncludedIndex());
            
            logger.info("Node {} updated nextIndex for {} to {}", nodeId, from, response.getLastIncludedIndex() + 1);
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void applyCommittedEntries() {
        if (!running.get()) return;
        
        lock.writeLock().lock();
        try {
            while (lastApplied.get() < commitIndex.get()) {
                long nextApply = lastApplied.get() + 1;
                
                if (nextApply <= lastSnapshotIndex) {
                    lastApplied.set(nextApply);
                    continue;
                }
                
                LogEntry entry = logManager.getEntry(nextApply);
                if (entry == null) {
                    break;
                }
                
                stateMachine.apply(entry);
                lastApplied.set(nextApply);
                
                if (entry.getType() == EntryType.CONFIGURATION) {
                    handleConfigurationEntry(entry);
                }
                
                CompletableFuture<ClientResponse> future = pendingRequests.remove(entry.getIndex());
                if (future != null) {
                    future.complete(new ClientResponse(true, "Applied successfully", null));
                }
                
                checkSnapshot();
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void checkSnapshot() {
        long logSize = logManager.getLastLogIndex() - lastSnapshotIndex;
        if (logSize >= config.getSnapshotThreshold()) {
            takeSnapshot();
        }
    }
    
    private void takeSnapshot() {
        long lastAppliedIndex = lastApplied.get();
        long lastAppliedTerm = 0;
        
        if (lastAppliedIndex > lastSnapshotIndex) {
            LogEntry entry = logManager.getEntry(lastAppliedIndex);
            if (entry != null) {
                lastAppliedTerm = entry.getTerm();
            } else if (lastAppliedIndex == lastSnapshotIndex) {
                lastAppliedTerm = lastSnapshotTerm;
            }
            
            byte[] snapshotData = stateMachine.getSnapshot();
            persistenceManager.saveSnapshot(lastAppliedIndex, lastAppliedTerm, snapshotData);
            
            logManager.truncateBefore(lastAppliedIndex + 1);
            
            lastSnapshotIndex = lastAppliedIndex;
            lastSnapshotTerm = lastAppliedTerm;
            
            logger.info("Node {} took snapshot at index={}", nodeId, lastAppliedIndex);
        }
    }
    
    private void handleConfigurationEntry(LogEntry entry) {
        if (jointConsensus && nextConfig != null) {
            currentConfig = nextConfig;
            nextConfig = null;
            jointConsensus = false;
            
            initializePeerState();
            
            logger.info("Node {} transitioned to new configuration: {}", nodeId, currentConfig.getPeers());
        }
    }
    
    public ClientResponse handleClientRequest(ClientRequest request) {
        lock.writeLock().lock();
        try {
            if (role != Role.LEADER) {
                return new ClientResponse(false, "Not leader", leaderId);
            }
            
            ClientSession session = sessions.get(request.getClientId());
            if (session == null) {
                session = new ClientSession(request.getClientId());
                sessions.put(request.getClientId(), session);
            }
            
            if (request.getSequenceNumber() <= session.getLastAppliedSeq()) {
                return new ClientResponse(true, "Already applied", null);
            }
            
            EntryType entryType;
            byte[] entryData;
            
            switch (request.getOperation()) {
                case PUT:
                    entryType = EntryType.PUT;
                    entryData = new KVCommand(request.getKey(), request.getValue()).toBytes();
                    break;
                case DELETE:
                    entryType = EntryType.DELETE;
                    entryData = new KVCommand(request.getKey(), null).toBytes();
                    break;
                case GET:
                    return handleReadIndexGet(request);
                default:
                    return new ClientResponse(false, "Unknown operation", null);
            }
            
            long lastIndex = logManager.getLastLogIndex();
            LogEntry newEntry = new LogEntry(currentTerm.get(), lastIndex + 1, entryType, entryData);
            logManager.appendEntry(newEntry);
            
            CompletableFuture<ClientResponse> future = new CompletableFuture<>();
            pendingRequests.put(newEntry.getIndex(), future);
            
            session.setLastSeq(newEntry.getIndex());
            
            try {
                ClientResponse response = future.get(5, TimeUnit.SECONDS);
                if (response.isSuccess()) {
                    session.setLastAppliedSeq(request.getSequenceNumber());
                }
                return response;
            } catch (Exception e) {
                pendingRequests.remove(newEntry.getIndex());
                return new ClientResponse(false, "Timeout: " + e.getMessage(), null);
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private ClientResponse handleReadIndexGet(ClientRequest request) {
        long readIndex = commitIndex.get();
        
        if (readIndex == 0) {
            byte[] value = ((com.raft.kv.KVStateMachine) stateMachine).get(request.getKey());
            return new ClientResponse(true, "Value from state machine", value);
        }
        
        AtomicBoolean confirmed = new AtomicBoolean(false);
        AtomicInteger acks = new AtomicInteger(1);
        
        Set<String> peers = currentConfig.getPeers();
        int total = peers.size();
        int majority = total / 2 + 1;
        
        logger.debug("Node {} performing ReadIndex for key={}, readIndex={}", nodeId, request.getKey(), readIndex);
        
        sendHeartbeats();
        
        try {
            Thread.sleep(config.getHeartbeatInterval() + 10);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        if (lastApplied.get() >= readIndex) {
            byte[] value = ((com.raft.kv.KVStateMachine) stateMachine).get(request.getKey());
            return new ClientResponse(true, "ReadIndex success", value);
        } else {
            lock.readLock().lock();
            try {
                while (lastApplied.get() < readIndex) {
                    lock.readLock().unlock();
                    try {
                        Thread.sleep(5);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return new ClientResponse(false, "Interrupted", null);
                    }
                    lock.readLock().lock();
                }
            } finally {
                lock.readLock().unlock();
            }
            
            byte[] value = ((com.raft.kv.KVStateMachine) stateMachine).get(request.getKey());
            return new ClientResponse(true, "ReadIndex success", value);
        }
    }
    
    public void addPeer(String peerId) {
        lock.writeLock().lock();
        try {
            if (jointConsensus) {
                logger.warn("Node {}: Cannot add peer, already in joint consensus", nodeId);
                return;
            }
            
            Set<String> newPeers = new HashSet<>(currentConfig.getPeers());
            newPeers.add(peerId);
            
            nextConfig = new Configuration(newPeers);
            jointConsensus = true;
            
            nextIndex.put(peerId, logManager.getLastLogIndex() + 1);
            matchIndex.put(peerId, 0L);
            
            long lastIndex = logManager.getLastLogIndex();
            LogEntry configEntry = new LogEntry(
                currentTerm.get(), lastIndex + 1, 
                EntryType.CONFIGURATION, nextConfig.serialize()
            );
            logManager.appendEntry(configEntry);
            
            logger.info("Node {} entered joint consensus, adding peer: {}", nodeId, peerId);
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public void removePeer(String peerId) {
        lock.writeLock().lock();
        try {
            if (jointConsensus) {
                logger.warn("Node {}: Cannot remove peer, already in joint consensus", nodeId);
                return;
            }
            
            Set<String> newPeers = new HashSet<>(currentConfig.getPeers());
            newPeers.remove(peerId);
            
            nextConfig = new Configuration(newPeers);
            jointConsensus = true;
            
            long lastIndex = logManager.getLastLogIndex();
            LogEntry configEntry = new LogEntry(
                currentTerm.get(), lastIndex + 1, 
                EntryType.CONFIGURATION, nextConfig.serialize()
            );
            logManager.appendEntry(configEntry);
            
            logger.info("Node {} entered joint consensus, removing peer: {}", nodeId, peerId);
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public Role getRole() {
        return role;
    }
    
    public String getNodeId() {
        return nodeId;
    }
    
    public long getCurrentTerm() {
        return currentTerm.get();
    }
    
    public String getLeaderId() {
        return leaderId;
    }
    
    public long getCommitIndex() {
        return commitIndex.get();
    }
    
    public long getLastApplied() {
        return lastApplied.get();
    }
    
    public long getLastLogIndex() {
        return logManager.getLastLogIndex();
    }
    
    public boolean isRunning() {
        return running.get();
    }
    
    public RaftConfig getConfig() {
        return config;
    }
    
    public StateMachine getStateMachine() {
        return stateMachine;
    }
}
