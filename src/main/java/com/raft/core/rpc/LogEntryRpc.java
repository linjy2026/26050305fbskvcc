package com.raft.core.rpc;

import com.raft.core.EntryType;
import com.raft.core.LogEntry;

import java.io.Serializable;

public class LogEntryRpc implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private long index;
    private EntryType type;
    private byte[] data;
    
    public LogEntryRpc() {
    }
    
    public LogEntryRpc(LogEntry entry) {
        this.term = entry.getTerm();
        this.index = entry.getIndex();
        this.type = entry.getType();
        this.data = entry.getData();
    }
    
    public LogEntry toLogEntry() {
        return new LogEntry(term, index, type, data);
    }
    
    public long getTerm() {
        return term;
    }
    
    public void setTerm(long term) {
        this.term = term;
    }
    
    public long getIndex() {
        return index;
    }
    
    public void setIndex(long index) {
        this.index = index;
    }
    
    public EntryType getType() {
        return type;
    }
    
    public void setType(EntryType type) {
        this.type = type;
    }
    
    public byte[] getData() {
        return data;
    }
    
    public void setData(byte[] data) {
        this.data = data;
    }
}
