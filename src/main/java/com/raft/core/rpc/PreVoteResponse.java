package com.raft.core.rpc;

import java.io.Serializable;

public class PreVoteResponse implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private boolean voteGranted;
    
    public PreVoteResponse() {
    }
    
    public PreVoteResponse(long term, boolean voteGranted) {
        this.term = term;
        this.voteGranted = voteGranted;
    }
    
    public long getTerm() {
        return term;
    }
    
    public void setTerm(long term) {
        this.term = term;
    }
    
    public boolean isVoteGranted() {
        return voteGranted;
    }
    
    public void setVoteGranted(boolean voteGranted) {
        this.voteGranted = voteGranted;
    }
}
