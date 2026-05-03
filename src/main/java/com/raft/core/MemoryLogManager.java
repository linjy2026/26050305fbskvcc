package com.raft.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class MemoryLogManager implements LogManager {
    private static final Logger logger = LoggerFactory.getLogger(MemoryLogManager.class);
    
    private final ConcurrentSkipListMap<Long, LogEntry> log = new ConcurrentSkipListMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private long firstLogIndex = 1;
    private long commitIndex = 0;
    
    public MemoryLogManager() {
    }
    
    @Override
    public LogEntry getEntry(long index) {
        lock.readLock().lock();
        try {
            return log.get(index);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public List<LogEntry> getEntries(long fromIndex, long toIndex) {
        lock.readLock().lock();
        try {
            List<LogEntry> entries = new ArrayList<>();
            for (long i = fromIndex; i <= toIndex; i++) {
                LogEntry entry = log.get(i);
                if (entry != null) {
                    entries.add(entry);
                }
            }
            return entries;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public long appendEntry(LogEntry entry) {
        lock.writeLock().lock();
        try {
            log.put(entry.getIndex(), entry);
            logger.debug("Appended log entry: index={}, term={}", entry.getIndex(), entry.getTerm());
            return entry.getIndex();
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    @Override
    public long appendEntries(List<LogEntry> entries) {
        lock.writeLock().lock();
        try {
            long lastIndex = 0;
            for (LogEntry entry : entries) {
                log.put(entry.getIndex(), entry);
                lastIndex = entry.getIndex();
            }
            return lastIndex;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    @Override
    public void truncateFrom(long index) {
        lock.writeLock().lock();
        try {
            long safeIndex = Math.max(index, commitIndex + 1);
            if (safeIndex > index) {
                logger.warn("Attempted to truncate at index={}, but commitIndex={}, truncating at {} instead", 
                           index, commitIndex, safeIndex);
            }
            
            List<Long> keysToRemove = new ArrayList<>();
            for (long key : log.keySet()) {
                if (key >= safeIndex) {
                    keysToRemove.add(key);
                }
            }
            for (long key : keysToRemove) {
                log.remove(key);
            }
            logger.info("Truncated log from index={}, remaining entries: {}", safeIndex, log.size());
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public void setCommitIndex(long commitIndex) {
        lock.writeLock().lock();
        try {
            this.commitIndex = Math.max(this.commitIndex, commitIndex);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    @Override
    public void truncateBefore(long index) {
        lock.writeLock().lock();
        try {
            List<Long> keysToRemove = new ArrayList<>();
            for (long key : log.keySet()) {
                if (key < index) {
                    keysToRemove.add(key);
                }
            }
            for (long key : keysToRemove) {
                log.remove(key);
            }
            if (index > firstLogIndex) {
                firstLogIndex = index;
            }
            logger.info("Truncated log before index={}, new firstIndex={}, remaining entries: {}", 
                    index, firstLogIndex, log.size());
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    @Override
    public long getLastLogIndex() {
        lock.readLock().lock();
        try {
            if (log.isEmpty()) {
                return 0;
            }
            return log.lastKey();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public long getLastLogTerm() {
        lock.readLock().lock();
        try {
            long lastIndex = getLastLogIndex();
            if (lastIndex == 0) {
                return 0;
            }
            LogEntry entry = log.get(lastIndex);
            return entry != null ? entry.getTerm() : 0;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public long getFirstLogIndex() {
        return firstLogIndex;
    }
    
    public int getLogSize() {
        return log.size();
    }
}
