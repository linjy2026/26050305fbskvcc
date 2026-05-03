package com.raft.kv;

import java.io.Serializable;
import java.util.Map;

public class SnapshotData implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long lastAppliedIndex;
    private long lastAppliedTerm;
    private Map<String, byte[]> data;
    
    public SnapshotData() {
    }
    
    public long getLastAppliedIndex() {
        return lastAppliedIndex;
    }
    
    public void setLastAppliedIndex(long lastAppliedIndex) {
        this.lastAppliedIndex = lastAppliedIndex;
    }
    
    public long getLastAppliedTerm() {
        return lastAppliedTerm;
    }
    
    public void setLastAppliedTerm(long lastAppliedTerm) {
        this.lastAppliedTerm = lastAppliedTerm;
    }
    
    public Map<String, byte[]> getData() {
        return data;
    }
    
    public void setData(Map<String, byte[]> data) {
        this.data = data;
    }
}
