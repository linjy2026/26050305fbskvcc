package com.raft.core;

import com.google.gson.Gson;

import java.io.Serializable;
import java.util.HashSet;
import java.util.Set;

public class Configuration implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Gson gson = new Gson();
    
    private Set<String> peers;
    
    public Configuration() {
        this.peers = new HashSet<>();
    }
    
    public Configuration(Set<String> peers) {
        this.peers = peers != null ? new HashSet<>(peers) : new HashSet<>();
    }
    
    public Set<String> getPeers() {
        return peers;
    }
    
    public void setPeers(Set<String> peers) {
        this.peers = peers;
    }
    
    public byte[] serialize() {
        return gson.toJson(this).getBytes();
    }
    
    public static Configuration deserialize(byte[] data) {
        if (data == null || data.length == 0) {
            return new Configuration();
        }
        String json = new String(data);
        return gson.fromJson(json, Configuration.class);
    }
}
