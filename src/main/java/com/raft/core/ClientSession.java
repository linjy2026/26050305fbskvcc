package com.raft.core;

import java.io.Serializable;

public class ClientSession implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String clientId;
    private long lastSeq;
    private long lastAppliedSeq;
    
    public ClientSession() {
    }
    
    public ClientSession(String clientId) {
        this.clientId = clientId;
        this.lastSeq = 0;
        this.lastAppliedSeq = 0;
    }
    
    public String getClientId() {
        return clientId;
    }
    
    public void setClientId(String clientId) {
        this.clientId = clientId;
    }
    
    public long getLastSeq() {
        return lastSeq;
    }
    
    public void setLastSeq(long lastSeq) {
        this.lastSeq = lastSeq;
    }
    
    public long getLastAppliedSeq() {
        return lastAppliedSeq;
    }
    
    public void setLastAppliedSeq(long lastAppliedSeq) {
        this.lastAppliedSeq = lastAppliedSeq;
    }
}
