package com.raft.core.rpc;

import java.io.Serializable;
import java.util.List;

public class AppendEntriesRequest implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private String leaderId;
    private long prevLogIndex;
    private long prevLogTerm;
    private List<LogEntryRpc> entries;
    private long leaderCommit;
    
    public AppendEntriesRequest() {
    }
    
    public AppendEntriesRequest(long term, String leaderId, long prevLogIndex, 
                                 long prevLogTerm, List<LogEntryRpc> entries, long leaderCommit) {
        this.term = term;
        this.leaderId = leaderId;
        this.prevLogIndex = prevLogIndex;
        this.prevLogTerm = prevLogTerm;
        this.entries = entries;
        this.leaderCommit = leaderCommit;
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
    
    public long getPrevLogIndex() {
        return prevLogIndex;
    }
    
    public void setPrevLogIndex(long prevLogIndex) {
        this.prevLogIndex = prevLogIndex;
    }
    
    public long getPrevLogTerm() {
        return prevLogTerm;
    }
    
    public void setPrevLogTerm(long prevLogTerm) {
        this.prevLogTerm = prevLogTerm;
    }
    
    public List<LogEntryRpc> getEntries() {
        return entries;
    }
    
    public void setEntries(List<LogEntryRpc> entries) {
        this.entries = entries;
    }
    
    public long getLeaderCommit() {
        return leaderCommit;
    }
    
    public void setLeaderCommit(long leaderCommit) {
        this.leaderCommit = leaderCommit;
    }
}
