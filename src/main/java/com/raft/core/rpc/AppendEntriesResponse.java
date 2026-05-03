package com.raft.core.rpc;

import java.io.Serializable;

public class AppendEntriesResponse implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private boolean success;
    private long lastLogIndex;
    private long lastLogTerm;
    
    public AppendEntriesResponse() {
    }
    
    public AppendEntriesResponse(long term, boolean success, long lastLogIndex, long lastLogTerm) {
        this.term = term;
        this.success = success;
        this.lastLogIndex = lastLogIndex;
        this.lastLogTerm = lastLogTerm;
    }
    
    public long getTerm() {
        return term;
    }
    
    public void setTerm(long term) {
        this.term = term;
    }
    
    public boolean isSuccess() {
        return success;
    }
    
    public void setSuccess(boolean success) {
        this.success = success;
    }
    
    public long getLastLogIndex() {
        return lastLogIndex;
    }
    
    public void setLastLogIndex(long lastLogIndex) {
        this.lastLogIndex = lastLogIndex;
    }
    
    public long getLastLogTerm() {
        return lastLogTerm;
    }
    
    public void setLastLogTerm(long lastLogTerm) {
        this.lastLogTerm = lastLogTerm;
    }
}
