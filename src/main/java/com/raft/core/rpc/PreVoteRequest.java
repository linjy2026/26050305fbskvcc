package com.raft.core.rpc;

import java.io.Serializable;

public class PreVoteRequest implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private String candidateId;
    private long lastLogIndex;
    private long lastLogTerm;
    
    public PreVoteRequest() {
    }
    
    public PreVoteRequest(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
        this.term = term;
        this.candidateId = candidateId;
        this.lastLogIndex = lastLogIndex;
        this.lastLogTerm = lastLogTerm;
    }
    
    public long getTerm() {
        return term;
    }
    
    public void setTerm(long term) {
        this.term = term;
    }
    
    public String getCandidateId() {
        return candidateId;
    }
    
    public void setCandidateId(String candidateId) {
        this.candidateId = candidateId;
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
