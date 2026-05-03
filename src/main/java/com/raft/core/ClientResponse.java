package com.raft.core;

import java.io.Serializable;

public class ClientResponse implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private boolean success;
    private String message;
    private byte[] value;
    private String leaderHint;
    
    public ClientResponse() {
    }
    
    public ClientResponse(boolean success, String message, byte[] value) {
        this.success = success;
        this.message = message;
        this.value = value;
        this.leaderHint = null;
    }
    
    public ClientResponse(boolean success, String message, String leaderHint) {
        this.success = success;
        this.message = message;
        this.leaderHint = leaderHint;
        this.value = null;
    }
    
    public boolean isSuccess() {
        return success;
    }
    
    public void setSuccess(boolean success) {
        this.success = success;
    }
    
    public String getMessage() {
        return message;
    }
    
    public void setMessage(String message) {
        this.message = message;
    }
    
    public byte[] getValue() {
        return value;
    }
    
    public void setValue(byte[] value) {
        this.value = value;
    }
    
    public String getLeaderHint() {
        return leaderHint;
    }
    
    public void setLeaderHint(String leaderHint) {
        this.leaderHint = leaderHint;
    }
}
