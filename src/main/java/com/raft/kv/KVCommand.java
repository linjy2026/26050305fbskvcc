package com.raft.kv;

import com.google.gson.Gson;

import java.io.Serializable;

public class KVCommand implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Gson gson = new Gson();
    
    private String key;
    private byte[] value;
    
    public KVCommand() {
    }
    
    public KVCommand(String key, byte[] value) {
        this.key = key;
        this.value = value;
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
    
    public byte[] toBytes() {
        return gson.toJson(this).getBytes();
    }
    
    public static KVCommand fromBytes(byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        String json = new String(data);
        return gson.fromJson(json, KVCommand.class);
    }
}
