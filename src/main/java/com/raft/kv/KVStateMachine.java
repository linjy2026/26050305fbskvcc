package com.raft.kv;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.raft.core.EntryType;
import com.raft.core.LogEntry;
import com.raft.core.StateMachine;
import com.raft.core.rpc.InstallSnapshotRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class KVStateMachine implements StateMachine {
    private static final Logger logger = LoggerFactory.getLogger(KVStateMachine.class);
    private static final Gson gson = new Gson();
    
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    
    private volatile Map<String, byte[]> data = new ConcurrentHashMap<>();
    private volatile long lastAppliedIndex = 0;
    private volatile long lastAppliedTerm = 0;
    
    public KVStateMachine() {
    }
    
    @Override
    public void apply(LogEntry entry) {
        lock.writeLock().lock();
        try {
            if (entry.getType() == EntryType.NOP) {
                lastAppliedIndex = entry.getIndex();
                lastAppliedTerm = entry.getTerm();
                return;
            }
            
            if (entry.getType() == EntryType.PUT) {
                KVCommand command = KVCommand.fromBytes(entry.getData());
                if (command != null) {
                    data.put(command.getKey(), command.getValue());
                    logger.debug("Applied PUT: key={}", command.getKey());
                }
            } else if (entry.getType() == EntryType.DELETE) {
                KVCommand command = KVCommand.fromBytes(entry.getData());
                if (command != null) {
                    data.remove(command.getKey());
                    logger.debug("Applied DELETE: key={}", command.getKey());
                }
            } else if (entry.getType() == EntryType.CONFIGURATION) {
                logger.debug("Applied configuration change, index={}", entry.getIndex());
            }
            
            lastAppliedIndex = entry.getIndex();
            lastAppliedTerm = entry.getTerm();
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public byte[] get(String key) {
        lock.readLock().lock();
        try {
            return data.get(key);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public boolean containsKey(String key) {
        lock.readLock().lock();
        try {
            return data.containsKey(key);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public Map<String, byte[]> getAllData() {
        lock.readLock().lock();
        try {
            return new ConcurrentHashMap<>(data);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public byte[] getSnapshot() {
        lock.readLock().lock();
        try {
            SnapshotData snapshotData = new SnapshotData();
            snapshotData.setLastAppliedIndex(lastAppliedIndex);
            snapshotData.setLastAppliedTerm(lastAppliedTerm);
            snapshotData.setData(new ConcurrentHashMap<>(data));
            return gson.toJson(snapshotData).getBytes();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public void installSnapshot(InstallSnapshotRequest request) {
        if (request.isDone()) {
            applySnapshot(request.getData());
        }
    }
    
    @Override
    public void applySnapshot(byte[] snapshotData) {
        if (snapshotData == null || snapshotData.length == 0) {
            return;
        }
        
        String json = new String(snapshotData);
        Type type = new TypeToken<SnapshotData>(){}.getType();
        SnapshotData snapshot = gson.fromJson(json, type);
        
        if (snapshot != null) {
            Map<String, byte[]> newData = new ConcurrentHashMap<>();
            if (snapshot.getData() != null) {
                newData.putAll(snapshot.getData());
            }
            
            lock.writeLock().lock();
            try {
                this.data = newData;
                this.lastAppliedIndex = snapshot.getLastAppliedIndex();
                this.lastAppliedTerm = snapshot.getLastAppliedTerm();
                
                logger.info("Applied snapshot atomically: lastAppliedIndex={}, data size={}", 
                        lastAppliedIndex, data.size());
            } finally {
                lock.writeLock().unlock();
            }
        }
    }
    
    public long getLastAppliedIndex() {
        lock.readLock().lock();
        try {
            return lastAppliedIndex;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public long getLastAppliedTerm() {
        lock.readLock().lock();
        try {
            return lastAppliedTerm;
        } finally {
            lock.readLock().unlock();
        }
    }
}
