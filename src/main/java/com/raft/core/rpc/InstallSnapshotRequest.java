package com.raft.core.rpc;

import java.io.Serializable;

public class InstallSnapshotRequest implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private String leaderId;
    private long lastIncludedIndex;
    private long lastIncludedTerm;
    private byte[] data;
    private long offset;
    private boolean done;
    
    public InstallSnapshotRequest() {
    }
    
    public InstallSnapshotRequest(long term, String leaderId, long lastIncludedIndex, 
                                   long lastIncludedTerm, byte[] data, long offset, boolean done) {
        this.term = term;
        this.leaderId = leaderId;
        this.lastIncludedIndex = lastIncludedIndex;
        this.lastIncludedTerm = lastIncludedTerm;
        this.data = data;
        this.offset = offset;
        this.done = done;
    }
    
    public long getTerm() {
        return term;
    }
    
    public void setTerm(long term) {
        this.term = term;
    }
    
    public String getLeaderId() {
        return leaderId;
    }
    
    public void setLeaderId(String leaderId) {
        this.leaderId = leaderId;
    }
    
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
    
    public byte[] getData() {
        return data;
    }
    
    public void setData(byte[] data) {
        this.data = data;
    }
    
    public long getOffset() {
        return offset;
    }
    
    public void setOffset(long offset) {
        this.offset = offset;
    }
    
    public boolean isDone() {
        return done;
    }
    
    public void setDone(boolean done) {
        this.done = done;
    }
}
