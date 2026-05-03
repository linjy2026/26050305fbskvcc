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

public class KVStateMachine implements StateMachine {
    private static final Logger logger = LoggerFactory.getLogger(KVStateMachine.class);
    private static final Gson gson = new Gson();
    
    private final Map<String, byte[]> data = new ConcurrentHashMap<>();
    private long lastAppliedIndex = 0;
    private long lastAppliedTerm = 0;
    
    public KVStateMachine() {
    }
    
    @Override
    public void apply(LogEntry entry) {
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
    }
    
    public byte[] get(String key) {
        return data.get(key);
    }
    
    public boolean containsKey(String key) {
        return data.containsKey(key);
    }
    
    public Map<String, byte[]> getAllData() {
        return new ConcurrentHashMap<>(data);
    }
    
    @Override
    public byte[] getSnapshot() {
        SnapshotData snapshotData = new SnapshotData();
        snapshotData.setLastAppliedIndex(lastAppliedIndex);
        snapshotData.setLastAppliedTerm(lastAppliedTerm);
        snapshotData.setData(data);
        return gson.toJson(snapshotData).getBytes();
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
            data.clear();
            if (snapshot.getData() != null) {
                data.putAll(snapshot.getData());
            }
            lastAppliedIndex = snapshot.getLastAppliedIndex();
            lastAppliedTerm = snapshot.getLastAppliedTerm();
            logger.info("Applied snapshot: lastAppliedIndex={}, data size={}", 
                        lastAppliedIndex, data.size());
        }
    }
    
    public long getLastAppliedIndex() {
        return lastAppliedIndex;
    }
    
    public long getLastAppliedTerm() {
        return lastAppliedTerm;
    }
}
