package com.raft.core;

import java.io.Serializable;

public class LogEntry implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private long term;
    private long index;
    private EntryType type;
    private byte[] data;
    
    public LogEntry() {
    }
    
    public LogEntry(long term, long index, EntryType type, byte[] data) {
        this.term = term;
        this.index = index;
        this.type = type;
        this.data = data;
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
    
    @Override
    public String toString() {
        return "LogEntry{" +
                "term=" + term +
                ", index=" + index +
                ", type=" + type +
                '}';
    }
}
