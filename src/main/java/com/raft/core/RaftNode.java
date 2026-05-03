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
    
    private final Map<String, Boolean> votesReceived = new ConcurrentHashMap<>();
    private final Map<String, Boolean> preVotesReceived = new ConcurrentHashMap<>();
    private volatile long readIndexTerm = 0;
    private final Map<String, Long> heartbeatAcks = new ConcurrentHashMap<>();
    private volatile boolean inPreVotePhase = false;
    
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
                    if (logManager instanceof MemoryLogManager) {
                        ((MemoryLogManager) logManager).setCommitIndex(commitIndex.get());
                    }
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
            
            inPreVotePhase = true;
            preVotesReceived.clear();
            preVotesReceived.put(nodeId, true);
            
            long preVoteTerm = currentTerm.get() + 1;
            
            logger.info("Node {} starting PreVote for term {}", nodeId, preVoteTerm);
            
            Set<String> currentPeers = currentConfig.getPeers();
            Set<String> nextPeers = jointConsensus && nextConfig != null ? nextConfig.getPeers() : currentPeers;
            
            long lastLogIndex = logManager.getLastLogIndex();
            long lastLogTerm = logManager.getLastLogTerm();
            
            Set<String> allVoters = new HashSet<>(currentPeers);
            if (jointConsensus && nextConfig != null) {
                allVoters.addAll(nextPeers);
            }
            
            for (String peer : allVoters) {
                if (peer.equals(nodeId)) continue;
                
                final String peerId = peer;
                scheduler.execute(() -> {
                    PreVoteRequest request = new PreVoteRequest(preVoteTerm, nodeId, lastLogIndex, lastLogTerm);
                    networkSimulator.sendPreVoteRequest(nodeId, peerId, request);
                });
            }
            
            final long expectedTerm = preVoteTerm;
            scheduler.schedule(() -> {
                lock.writeLock().lock();
                try {
                    if (inPreVotePhase && currentTerm.get() + 1 == expectedTerm) {
                        logger.info("Node {} PreVote timeout, term={}", nodeId, expectedTerm);
                        inPreVotePhase = false;
                    }
                } finally {
                    lock.writeLock().unlock();
                }
            }, config.getElectionTimeoutMax() + 50, TimeUnit.MILLISECONDS);
            
        } finally {
            lock.writeLock().unlock();
            resetElectionTimer();
        }
    }
    
    private void startRealElection() {
        lock.writeLock().lock();
        try {
            if (role == Role.LEADER || !inPreVotePhase) return;
            
            inPreVotePhase = false;
            long newTerm = currentTerm.incrementAndGet();
            role = Role.CANDIDATE;
            votedFor = nodeId;
            leaderId = null;
            votesReceived.clear();
            votesReceived.put(nodeId, true);
            
            logger.info("Node {} starting real election for term {}", nodeId, newTerm);
            
            saveState();
            
            Set<String> currentPeers = currentConfig.getPeers();
            Set<String> nextPeers = jointConsensus && nextConfig != null ? nextConfig.getPeers() : currentPeers;
            
            long lastLogIndex = logManager.getLastLogIndex();
            long lastLogTerm = logManager.getLastLogTerm();
            
            Set<String> allVoters = new HashSet<>(currentPeers);
            if (jointConsensus && nextConfig != null) {
                allVoters.addAll(nextPeers);
            }
            
            for (String peer : allVoters) {
                if (peer.equals(nodeId)) continue;
                
                final String peerId = peer;
                scheduler.execute(() -> {
                    VoteRequest request = new VoteRequest(newTerm, nodeId, lastLogIndex, lastLogTerm);
                    networkSimulator.sendVoteRequest(nodeId, peerId, request);
                });
            }
            
            final long electionTerm = newTerm;
            scheduler.schedule(() -> {
                lock.writeLock().lock();
                try {
                    if (role == Role.CANDIDATE && currentTerm.get() == electionTerm) {
                        logger.info("Node {} election timeout, term={}", nodeId, electionTerm);
                        becomeFollower(electionTerm, null);
                    }
                } finally {
                    lock.writeLock().unlock();
                }
            }, config.getElectionTimeoutMax() + 50, TimeUnit.MILLISECONDS);
            
        } finally {
            lock.writeLock().unlock();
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
                votesReceived.put(from, true);
                
                Set<String> currentPeers = currentConfig.getPeers();
                Set<String> nextPeers = jointConsensus && nextConfig != null ? nextConfig.getPeers() : currentPeers;
                
                int currentMajority = currentPeers.size() / 2 + 1;
                int nextMajority = jointConsensus ? (nextPeers.size() / 2 + 1) : currentMajority;
                
                int currentVotes = 0;
                for (String peer : currentPeers) {
                    if (votesReceived.containsKey(peer)) {
                        currentVotes++;
                    }
                }
                
                boolean hasCurrentMajority = currentVotes >= currentMajority;
                boolean hasNextMajority = true;
                
                if (jointConsensus) {
                    int nextVotes = 0;
                    for (String peer : nextPeers) {
                        if (votesReceived.containsKey(peer)) {
                            nextVotes++;
                        }
                    }
                    hasNextMajority = nextVotes >= nextMajority;
                }
                
                logger.debug("Node {} election vote count: current={}/{}, next={}/{}, joint={}",
                        nodeId, currentVotes, currentMajority, 
                        jointConsensus ? (getNextVotes(nextPeers)) : currentVotes, nextMajority,
                        jointConsensus);
                
                if (hasCurrentMajority && hasNextMajority) {
                    logger.info("Node {} won election with both configs: current={}/{}, next={}/{}",
                            nodeId, currentVotes, currentMajority, 
                            jointConsensus ? getNextVotes(nextPeers) : currentVotes, nextMajority);
                    becomeLeader();
                }
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private int getNextVotes(Set<String> nextPeers) {
        int count = 0;
        for (String peer : nextPeers) {
            if (votesReceived.containsKey(peer)) {
                count++;
            }
        }
        return count;
    }
    
    public PreVoteResponse handlePreVoteRequest(PreVoteRequest request) {
        lock.writeLock().lock();
        try {
            long term = request.getTerm();
            String candidateId = request.getCandidateId();
            
            logger.debug("Node {} received PreVoteRequest from {} for term {}", nodeId, candidateId, term);
            
            if (term < currentTerm.get() + 1) {
                return new PreVoteResponse(currentTerm.get(), false);
            }
            
            boolean canGrantPreVote = false;
            
            long lastLogIndex = logManager.getLastLogIndex();
            long lastLogTerm = logManager.getLastLogTerm();
            
            boolean candidateLogUpToDate = false;
            if (request.getLastLogTerm() > lastLogTerm) {
                candidateLogUpToDate = true;
            } else if (request.getLastLogTerm() == lastLogTerm) {
                candidateLogUpToDate = request.getLastLogIndex() >= lastLogIndex;
            }
            
            if (candidateLogUpToDate) {
                canGrantPreVote = true;
                logger.info("Node {} granted PreVote to {} in term {}", nodeId, candidateId, term);
            }
            
            return new PreVoteResponse(currentTerm.get(), canGrantPreVote);
            
        } finally {
            lock.writeLock().unlock();
            if (role != Role.LEADER) {
                resetElectionTimer();
            }
        }
    }
    
    public void handlePreVoteResponse(PreVoteResponse response, String from) {
        lock.writeLock().lock();
        try {
            if (!inPreVotePhase) return;
            
            long term = response.getTerm();
            
            if (term > currentTerm.get()) {
                becomeFollower(term, null);
                inPreVotePhase = false;
                return;
            }
            
            if (response.isVoteGranted()) {
                logger.info("Node {} received PreVote from {} for term {}", nodeId, from, currentTerm.get() + 1);
                preVotesReceived.put(from, true);
                
                Set<String> currentPeers = currentConfig.getPeers();
                Set<String> nextPeers = jointConsensus && nextConfig != null ? nextConfig.getPeers() : currentPeers;
                
                int currentMajority = currentPeers.size() / 2 + 1;
                int nextMajority = jointConsensus ? (nextPeers.size() / 2 + 1) : currentMajority;
                
                int currentVotes = 0;
                for (String peer : currentPeers) {
                    if (preVotesReceived.containsKey(peer)) {
                        currentVotes++;
                    }
                }
                
                boolean hasCurrentMajority = currentVotes >= currentMajority;
                boolean hasNextMajority = true;
                
                if (jointConsensus) {
                    int nextVotes = 0;
                    for (String peer : nextPeers) {
                        if (preVotesReceived.containsKey(peer)) {
                            nextVotes++;
                        }
                    }
                    hasNextMajority = nextVotes >= nextMajority;
                }
                
                if (hasCurrentMajority && hasNextMajority) {
                    logger.info("Node {} won PreVote, starting real election", nodeId);
                    startRealElection();
                }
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
                if (logManager instanceof MemoryLogManager) {
                    ((MemoryLogManager) logManager).setCommitIndex(newCommitIndex);
                }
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
            
            if (response.isSuccess()) {
                heartbeatAcks.put(from, response.getLastLogIndex());
            }
            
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
            if (entry == null) {
                continue;
            }
            
            if (entry.getTerm() != currentTerm.get() && !jointConsensus) {
                continue;
            }
            
            Set<String> currentPeers = currentConfig.getPeers();
            Set<String> nextPeers = jointConsensus && nextConfig != null ? nextConfig.getPeers() : currentPeers;
            
            int currentMatchCount = 1;
            int nextMatchCount = 1;
            
            for (String peer : currentPeers) {
                if (peer.equals(nodeId)) continue;
                if (matchIndex.getOrDefault(peer, 0L) >= N) {
                    currentMatchCount++;
                }
            }
            
            int currentMajority = currentPeers.size() / 2 + 1;
            boolean hasCurrentMajority = currentMatchCount >= currentMajority;
            
            boolean hasNextMajority = true;
            if (jointConsensus && nextConfig != null) {
                nextMatchCount = 1;
                for (String peer : nextPeers) {
                    if (peer.equals(nodeId)) continue;
                    if (matchIndex.getOrDefault(peer, 0L) >= N) {
                        nextMatchCount++;
                    }
                }
                int nextMajority = nextPeers.size() / 2 + 1;
                hasNextMajority = nextMatchCount >= nextMajority;
            }
            
            if (jointConsensus) {
                logger.debug("Node {} updateCommitIndex: N={}, current={}/{}, next={}/{}, joint=true",
                        nodeId, N, currentMatchCount, currentMajority, nextMatchCount, 
                        jointConsensus ? (nextPeers.size() / 2 + 1) : currentMajority);
            }
            
            if (hasCurrentMajority && hasNextMajority) {
                commitIndex.set(N);
                if (logManager instanceof MemoryLogManager) {
                    ((MemoryLogManager) logManager).setCommitIndex(N);
                }
                logger.info("Node {} committed index {}, current={}/{}, next={}/{}", 
                           nodeId, N, currentMatchCount, currentMajority,
                           jointConsensus ? nextMatchCount : currentMatchCount,
                           jointConsensus ? (nextPeers.size() / 2 + 1) : currentMajority);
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
                String hint = leaderId != null ? leaderId : "unknown";
                return new ClientResponse(false, "Not leader. Current leader: " + hint, hint);
            }
            
            long logSize = logManager.getLastLogIndex() - lastApplied.get();
            if (logSize > config.getMaxLogSize()) {
                return new ClientResponse(false, "Server busy: log too far behind. Please retry later.", leaderId);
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
                    return new ClientResponse(false, "Unknown operation", leaderId);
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
                return new ClientResponse(false, "Timeout: " + e.getMessage(), leaderId);
            }
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private ClientResponse handleReadIndexGet(ClientRequest request) {
        lock.writeLock().lock();
        try {
            long readIndex = commitIndex.get();
            long readTerm = currentTerm.get();
            
            logger.debug("Node {} starting ReadIndex for key={}, readIndex={}, readTerm={}",
                    nodeId, request.getKey(), readIndex, readTerm);
            
            if (readIndex == 0) {
                byte[] value = ((com.raft.kv.KVStateMachine) stateMachine).get(request.getKey());
                return new ClientResponse(true, "Value from state machine", value);
            }
            
            LogEntry entry = logManager.getEntry(readIndex);
            if (entry != null && entry.getTerm() != currentTerm.get()) {
                logger.warn("Node {} ReadIndex: entry at index {} has term {} != current term {}",
                        nodeId, readIndex, entry.getTerm(), currentTerm.get());
            }
            
            Set<String> currentPeers = currentConfig.getPeers();
            Set<String> nextPeers = jointConsensus && nextConfig != null ? nextConfig.getPeers() : currentPeers;
            
            heartbeatAcks.clear();
            heartbeatAcks.put(nodeId, readIndex);
            
            Set<String> allPeers = new HashSet<>(currentPeers);
            if (jointConsensus && nextConfig != null) {
                allPeers.addAll(nextPeers);
            }
            
            for (String peer : allPeers) {
                if (peer.equals(nodeId)) continue;
                scheduler.execute(() -> sendAppendEntries(peer));
            }
            
            long waitStartTime = System.currentTimeMillis();
            long maxWaitTime = config.getElectionTimeoutMin();
            boolean majorityConfirmed = false;
            
            while (System.currentTimeMillis() - waitStartTime < maxWaitTime) {
                int currentAcks = 0;
                int nextAcks = 0;
                
                for (String peer : currentPeers) {
                    if (heartbeatAcks.containsKey(peer)) {
                        currentAcks++;
                    }
                }
                
                int currentMajority = currentPeers.size() / 2 + 1;
                boolean hasCurrentMajority = currentAcks >= currentMajority;
                
                boolean hasNextMajority = true;
                if (jointConsensus && nextConfig != null) {
                    for (String peer : nextPeers) {
                        if (heartbeatAcks.containsKey(peer)) {
                            nextAcks++;
                        }
                    }
                    int nextMajority = nextPeers.size() / 2 + 1;
                    hasNextMajority = nextAcks >= nextMajority;
                }
                
                if (hasCurrentMajority && hasNextMajority) {
                    majorityConfirmed = true;
                    logger.debug("Node {} ReadIndex: confirmed majority, current={}/{}, next={}/{}",
                            nodeId, currentAcks, currentMajority,
                            jointConsensus ? nextAcks : currentAcks,
                            jointConsensus ? (nextPeers.size() / 2 + 1) : currentMajority);
                    break;
                }
                
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return new ClientResponse(false, "Interrupted", null);
                }
            }
            
            if (!majorityConfirmed) {
                logger.warn("Node {} ReadIndex: failed to get majority confirmation within timeout", nodeId);
                return new ClientResponse(false, "Failed to get majority confirmation", null);
            }
            
            logger.debug("Node {} ReadIndex: waiting for lastApplied({}) >= readIndex({})",
                    nodeId, lastApplied.get(), readIndex);
            
            while (lastApplied.get() < readIndex) {
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return new ClientResponse(false, "Interrupted", null);
                }
            }
            
            logger.debug("Node {} ReadIndex: lastApplied({}) >= readIndex({}), reading state machine",
                    nodeId, lastApplied.get(), readIndex);
            
            byte[] value = ((com.raft.kv.KVStateMachine) stateMachine).get(request.getKey());
            return new ClientResponse(true, "ReadIndex success", value);
            
        } finally {
            lock.writeLock().unlock();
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
