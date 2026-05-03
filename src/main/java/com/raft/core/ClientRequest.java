package com.raft.core;

import java.io.Serializable;

public class ClientRequest implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String clientId;
    private long sequenceNumber;
    private ClientOperation operation;
    private String key;
    private byte[] value;
    
    public ClientRequest() {
    }
    
    public ClientRequest(String clientId, long sequenceNumber, ClientOperation operation, String key, byte[] value) {
        this.clientId = clientId;
        this.sequenceNumber = sequenceNumber;
        this.operation = operation;
        this.key = key;
        this.value = value;
    }
    
    public String getClientId() {
        return clientId;
    }
    
    public void setClientId(String clientId) {
        this.clientId = clientId;
    }
    
    public long getSequenceNumber() {
        return sequenceNumber;
    }
    
    public void setSequenceNumber(long sequenceNumber) {
        this.sequenceNumber = sequenceNumber;
    }
    
    public ClientOperation getOperation() {
        return operation;
    }
    
    public void setOperation(ClientOperation operation) {
        this.operation = operation;
    }
    
    public String getKey() {
        return key;
    }
    
    public void setKey(String key) {
        this.key = key;
    }
    
    public byte[] getValue() {
        return value;
    }
    
    public void setValue(byte[] value) {
        this.value = value;
    }
}
