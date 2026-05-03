package com.raft.core.rpc;

import java.io.Serializable;

public class InstallSnapshotResponse implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private long lastIncludedIndex;
    
    public InstallSnapshotResponse() {
    }
    
    public InstallSnapshotResponse(long term, long lastIncludedIndex) {
        this.term = term;
        this.lastIncludedIndex = lastIncludedIndex;
    }
    
    public long getTerm() {
        return term;
    }
    
    public void setTerm(long term) {
        this.term = term;
    }
    
    public long getLastIncludedIndex() {
        return lastIncludedIndex;
    }
    
    public void setLastIncludedIndex(long lastIncludedIndex) {
        this.lastIncludedIndex = lastIncludedIndex;
    }
}
