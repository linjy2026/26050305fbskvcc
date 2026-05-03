package com.raft.client;

import com.raft.core.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;

public class RaftClient {
    private static final Logger logger = LoggerFactory.getLogger(RaftClient.class);
    
    private final String clientId;
    private final Set<String> serverIds;
    private final Map<String, RaftNode> servers;
    
    private String currentLeader;
    private long sequenceNumber = 0;
    private final Random random = new Random();
    
    public RaftClient(String clientId, Set<String> serverIds, Map<String, RaftNode> servers) {
        this.clientId = clientId;
        this.serverIds = serverIds;
        this.servers = servers;
    }
    
    public ClientResponse put(String key, byte[] value) {
        return sendRequest(ClientOperation.PUT, key, value);
    }
    
    public ClientResponse put(String key, String value) {
        return put(key, value.getBytes());
    }
    
    public ClientResponse get(String key) {
        return sendRequest(ClientOperation.GET, key, null);
    }
    
    public ClientResponse delete(String key) {
        return sendRequest(ClientOperation.DELETE, key, null);
    }
    
    private ClientResponse sendRequest(ClientOperation operation, String key, byte[] value) {
        long seq = ++sequenceNumber;
        ClientRequest request = new ClientRequest(clientId, seq, operation, key, value);
        
        int attempts = 0;
        int maxAttempts = 10;
        
        while (attempts < maxAttempts) {
            attempts++;
            
            String target = currentLeader;
            if (target == null || !isServerAlive(target)) {
                target = pickRandomServer();
                currentLeader = null;
            }
            
            if (target == null) {
                logger.warn("No available servers");
                return new ClientResponse(false, "No available servers", null);
            }
            
            RaftNode server = servers.get(target);
            if (server == null) {
                currentLeader = null;
                continue;
            }
            
            try {
                ClientResponse response = server.handleClientRequest(request);
                
                if (response.isSuccess()) {
                    currentLeader = target;
                    return response;
                } else {
                    if (response.getLeaderHint() != null && !response.getLeaderHint().equals("unknown")) {
                        String newLeader = response.getLeaderHint();
                        if (!newLeader.equals(currentLeader)) {
                            logger.info("Received leader hint: {}, switching from {}", newLeader, currentLeader);
                            currentLeader = newLeader;
                        }
                    } else {
                        currentLeader = null;
                    }
                    
                    if (response.getMessage() != null && response.getMessage().contains("Server busy")) {
                        try {
                            Thread.sleep(500);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return new ClientResponse(false, "Interrupted", null);
                        }
                    } else {
                        try {
                            Thread.sleep(100 * Math.min(attempts, 5));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return new ClientResponse(false, "Interrupted", null);
                        }
                    }
                }
            } catch (Exception e) {
                logger.error("Error sending request to server {}: {}", target, e.getMessage());
                currentLeader = null;
                try {
                    Thread.sleep(100 * Math.min(attempts, 5));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return new ClientResponse(false, "Interrupted", null);
                }
            }
        }
        
        return new ClientResponse(false, "Max attempts exceeded", null);
    }
    
    private boolean isServerAlive(String serverId) {
        RaftNode server = servers.get(serverId);
        return server != null && server.isRunning();
    }
    
    private String pickRandomServer() {
        List<String> aliveServers = new ArrayList<>();
        for (String serverId : serverIds) {
            if (isServerAlive(serverId)) {
                aliveServers.add(serverId);
            }
        }
        
        if (aliveServers.isEmpty()) {
            return null;
        }
        
        return aliveServers.get(random.nextInt(aliveServers.size()));
    }
    
    public String getCurrentLeader() {
        return currentLeader;
    }
    
    public String getClientId() {
        return clientId;
    }
}
