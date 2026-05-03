package com.raft.persistence;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.raft.core.LogEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.lang.reflect.Type;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class PersistenceManager {
    private static final Logger logger = LoggerFactory.getLogger(PersistenceManager.class);
    private static final Gson gson = new Gson();
    
    private final String dataDir;
    private final String nodeId;
    
    private final String stateFile;
    private final String logFile;
    private final String snapshotFile;
    private final String snapshotMetaFile;
    
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    
    private Map<Long, LogEntry> logCache = new ConcurrentHashMap<>();
    private long lastCachedIndex = 0;
    
    public PersistenceManager(String dataDir, String nodeId) {
        this.dataDir = dataDir;
        this.nodeId = nodeId;
        
        Path dirPath = Paths.get(dataDir, nodeId);
        try {
            Files.createDirectories(dirPath);
        } catch (IOException e) {
            logger.error("Failed to create data directory", e);
        }
        
        this.stateFile = dirPath.resolve("state.json").toString();
        this.logFile = dirPath.resolve("log.dat").toString();
        this.snapshotFile = dirPath.resolve("snapshot.dat").toString();
        this.snapshotMetaFile = dirPath.resolve("snapshot_meta.json").toString();
    }
    
    public void saveTerm(long term) {
        lock.writeLock().lock();
        try {
            StateData state = loadStateData();
            if (state == null) {
                state = new StateData();
            }
            state.setCurrentTerm(term);
            saveStateData(state);
            logger.debug("Saved term: {}", term);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public long loadTerm() {
        lock.readLock().lock();
        try {
            StateData state = loadStateData();
            return state != null ? state.getCurrentTerm() : 0;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public void saveVotedFor(String votedFor) {
        lock.writeLock().lock();
        try {
            StateData state = loadStateData();
            if (state == null) {
                state = new StateData();
            }
            state.setVotedFor(votedFor);
            saveStateData(state);
            logger.debug("Saved votedFor: {}", votedFor);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public String loadVotedFor() {
        lock.readLock().lock();
        try {
            StateData state = loadStateData();
            return state != null ? state.getVotedFor() : null;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private void saveStateData(StateData state) {
        try (Writer writer = new FileWriter(stateFile)) {
            gson.toJson(state, writer);
        } catch (IOException e) {
            logger.error("Failed to save state data", e);
        }
    }
    
    private StateData loadStateData() {
        File file = new File(stateFile);
        if (!file.exists()) {
            return null;
        }
        
        try (Reader reader = new FileReader(file)) {
            return gson.fromJson(reader, StateData.class);
        } catch (IOException e) {
            logger.error("Failed to load state data", e);
            return null;
        }
    }
    
    public void saveLogEntry(LogEntry entry) {
        lock.writeLock().lock();
        try {
            logCache.put(entry.getIndex(), entry);
            if (entry.getIndex() > lastCachedIndex) {
                lastCachedIndex = entry.getIndex();
            }
            
            try (ObjectOutputStream oos = new ObjectOutputStream(
                    new FileOutputStream(logFile, true))) {
                oos.writeObject(entry);
                logger.debug("Persisted log entry: index={}", entry.getIndex());
            } catch (IOException e) {
                logger.error("Failed to save log entry", e);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public LogEntry loadLogEntry(long index) {
        lock.readLock().lock();
        try {
            if (logCache.containsKey(index)) {
                return logCache.get(index);
            }
            
            if (!new File(logFile).exists()) {
                return null;
            }
            
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(logFile))) {
                while (true) {
                    try {
                        LogEntry entry = (LogEntry) ois.readObject();
                        logCache.put(entry.getIndex(), entry);
                        if (entry.getIndex() > lastCachedIndex) {
                            lastCachedIndex = entry.getIndex();
                        }
                        if (entry.getIndex() == index) {
                            return entry;
                        }
                    } catch (EOFException e) {
                        break;
                    }
                }
            } catch (IOException | ClassNotFoundException e) {
                logger.error("Failed to load log entry", e);
            }
            
            return logCache.get(index);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public List<LogEntry> loadAllLogEntries() {
        lock.readLock().lock();
        try {
            List<LogEntry> entries = new ArrayList<>();
            
            if (!new File(logFile).exists()) {
                return entries;
            }
            
            try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(logFile))) {
                while (true) {
                    try {
                        LogEntry entry = (LogEntry) ois.readObject();
                        entries.add(entry);
                        logCache.put(entry.getIndex(), entry);
                        if (entry.getIndex() > lastCachedIndex) {
                            lastCachedIndex = entry.getIndex();
                        }
                    } catch (EOFException e) {
                        break;
                    }
                }
            } catch (IOException | ClassNotFoundException e) {
                logger.error("Failed to load all log entries", e);
            }
            
            return entries;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public void saveSnapshot(long lastIncludedIndex, long lastIncludedTerm, byte[] data) {
        lock.writeLock().lock();
        try {
            SnapshotMetadata meta = new SnapshotMetadata();
            meta.setLastIncludedIndex(lastIncludedIndex);
            meta.setLastIncludedTerm(lastIncludedTerm);
            
            try (Writer writer = new FileWriter(snapshotMetaFile)) {
                gson.toJson(meta, writer);
            } catch (IOException e) {
                logger.error("Failed to save snapshot metadata", e);
            }
            
            try (FileOutputStream fos = new FileOutputStream(snapshotFile)) {
                fos.write(data);
            } catch (IOException e) {
                logger.error("Failed to save snapshot data", e);
            }
            
            logger.info("Saved snapshot: index={}, term={}", lastIncludedIndex, lastIncludedTerm);
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public long loadSnapshotLastIndex() {
        lock.readLock().lock();
        try {
            SnapshotMetadata meta = loadSnapshotMetadata();
            return meta != null ? meta.getLastIncludedIndex() : 0;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public long loadSnapshotLastTerm() {
        lock.readLock().lock();
        try {
            SnapshotMetadata meta = loadSnapshotMetadata();
            return meta != null ? meta.getLastIncludedTerm() : 0;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public byte[] loadSnapshotData() {
        lock.readLock().lock();
        try {
            File file = new File(snapshotFile);
            if (!file.exists()) {
                return null;
            }
            
            try (FileInputStream fis = new FileInputStream(file)) {
                byte[] data = new byte[(int) file.length()];
                fis.read(data);
                return data;
            } catch (IOException e) {
                logger.error("Failed to load snapshot data", e);
                return null;
            }
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private SnapshotMetadata loadSnapshotMetadata() {
        File file = new File(snapshotMetaFile);
        if (!file.exists()) {
            return null;
        }
        
        try (Reader reader = new FileReader(file)) {
            return gson.fromJson(reader, SnapshotMetadata.class);
        } catch (IOException e) {
            logger.error("Failed to load snapshot metadata", e);
            return null;
        }
    }
    
    public void clearLog(long fromIndex) {
        lock.writeLock().lock();
        try {
            logCache.keySet().removeIf(index -> index >= fromIndex);
            logger.info("Cleared log from index={}", fromIndex);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public void deleteAll() {
        lock.writeLock().lock();
        try {
            deleteFile(stateFile);
            deleteFile(logFile);
            deleteFile(snapshotFile);
            deleteFile(snapshotMetaFile);
            logCache.clear();
            lastCachedIndex = 0;
            logger.info("Deleted all persistent data for node {}", nodeId);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void deleteFile(String path) {
        File file = new File(path);
        if (file.exists()) {
            file.delete();
        }
    }
    
    private static class StateData implements Serializable {
        private long currentTerm;
        private String votedFor;
        
        public long getCurrentTerm() {
            return currentTerm;
        }
        
        public void setCurrentTerm(long currentTerm) {
            this.currentTerm = currentTerm;
        }
        
        public String getVotedFor() {
            return votedFor;
        }
        
        public void setVotedFor(String votedFor) {
            this.votedFor = votedFor;
        }
    }
    
    private static class SnapshotMetadata implements Serializable {
        private long lastIncludedIndex;
        private long lastIncludedTerm;
        
        public long getLastIncludedIndex() {
            return lastIncludedIndex;
        }
        
        public void setLastIncludedIndex(long lastIncludedIndex) {
            this.lastIncludedIndex = lastIncludedIndex;
        }
        
        public long getLastIncludedTerm() {
            return lastIncludedTerm;
        }
        
        public void setLastIncludedTerm(long lastIncludedTerm) {
            this.lastIncludedTerm = lastIncludedTerm;
        }
    }
}
