package com.raft.test;

import com.raft.client.RaftClient;
import com.raft.core.*;
import com.raft.factory.RaftNodeFactory;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class RaftBasicTest {
    private static final Logger logger = LoggerFactory.getLogger(RaftBasicTest.class);
    private static final String TEST_DATA_DIR = "./test_data";
    
    private RaftNodeFactory factory;
    private Set<String> nodeIds;
    
    @BeforeEach
    void setUp() throws Exception {
        deleteDirectory(Paths.get(TEST_DATA_DIR));
        Files.createDirectories(Paths.get(TEST_DATA_DIR));
        
        nodeIds = new HashSet<>();
        nodeIds.add("node1");
        nodeIds.add("node2");
        nodeIds.add("node3");
        
        factory = new RaftNodeFactory(TEST_DATA_DIR);
        
        for (String nodeId : nodeIds) {
            Set<String> peers = new HashSet<>(nodeIds);
            peers.remove(nodeId);
            factory.createNode(nodeId, peers);
        }
    }
    
    @AfterEach
    void tearDown() {
        if (factory != null) {
            factory.stopAllNodes();
        }
        try {
            deleteDirectory(Paths.get(TEST_DATA_DIR));
        } catch (Exception e) {
            logger.warn("Failed to clean up test directory", e);
        }
    }
    
    private void deleteDirectory(Path path) throws Exception {
        if (Files.exists(path)) {
            Files.walk(path)
                 .sorted(Comparator.reverseOrder())
                 .map(Path::toFile)
                 .forEach(File::delete);
        }
    }
    
    @Test
    @Order(1)
    void testLeaderElection() {
        logger.info("=== Test: Leader Election ===");
        
        factory.startAllNodes();
        
        factory.waitForLeader(5000);
        
        String leader = factory.findLeader();
        assertNotNull(leader, "Leader should be elected");
        assertEquals(1, factory.getLeaderCount(), "Should have exactly one leader");
        
        logger.info("Leader elected: {}", leader);
        factory.printStatus();
        
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        assertEquals(1, factory.getLeaderCount(), "Should still have exactly one leader after stabilization");
    }
    
    @Test
    @Order(2)
    void testLeaderReElection() throws Exception {
        logger.info("=== Test: Leader Re-Election ===");
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
        
        String originalLeader = factory.findLeader();
        assertNotNull(originalLeader);
        logger.info("Original leader: {}", originalLeader);
        
        factory.stopNode(originalLeader);
        logger.info("Stopped leader: {}", originalLeader);
        
        Thread.sleep(2000);
        
        String newLeader = factory.findLeader();
        assertNotNull(newLeader, "New leader should be elected");
        assertNotEquals(originalLeader, newLeader, "New leader should be different from original");
        logger.info("New leader: {}", newLeader);
        
        factory.startNode(originalLeader);
        Thread.sleep(1000);
        
        assertEquals(1, factory.getLeaderCount(), "Should have exactly one leader after original rejoins");
        
        factory.printStatus();
    }
    
    @Test
    @Order(3)
    void testBasicKVOperations() {
        logger.info("=== Test: Basic KV Operations ===");
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
        
        RaftClient client = new RaftClient("client1", nodeIds, factory.getNodes());
        
        ClientResponse putResp = client.put("key1", "value1");
        assertTrue(putResp.isSuccess(), "Put should succeed: " + putResp.getMessage());
        logger.info("Put key1=value1: {}", putResp.isSuccess());
        
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        ClientResponse getResp = client.get("key1");
        assertTrue(getResp.isSuccess(), "Get should succeed");
        assertNotNull(getResp.getValue(), "Value should not be null");
        assertEquals("value1", new String(getResp.getValue()), "Value should match");
        logger.info("Get key1: {}", new String(getResp.getValue()));
        
        ClientResponse putResp2 = client.put("key1", "value2");
        assertTrue(putResp2.isSuccess(), "Update should succeed");
        logger.info("Put key1=value2: {}", putResp2.isSuccess());
        
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        ClientResponse getResp2 = client.get("key1");
        assertEquals("value2", new String(getResp2.getValue()), "Updated value should match");
        logger.info("Get key1 after update: {}", new String(getResp2.getValue()));
        
        ClientResponse deleteResp = client.delete("key1");
        assertTrue(deleteResp.isSuccess(), "Delete should succeed");
        logger.info("Delete key1: {}", deleteResp.isSuccess());
        
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        ClientResponse getResp3 = client.get("key1");
        assertTrue(getResp3.isSuccess(), "Get after delete should succeed");
        assertNull(getResp3.getValue(), "Value should be null after delete");
        logger.info("Get key1 after delete: value is null={}", getResp3.getValue() == null);
        
        factory.printStatus();
    }
    
    @Test
    @Order(4)
    void testLogReplication() throws Exception {
        logger.info("=== Test: Log Replication ===");
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
        
        RaftClient client = new RaftClient("client2", nodeIds, factory.getNodes());
        
        for (int i = 0; i < 10; i++) {
            String key = "key" + i;
            String value = "value" + i;
            ClientResponse resp = client.put(key, value);
            assertTrue(resp.isSuccess(), "Put " + key + " should succeed");
        }
        
        Thread.sleep(500);
        
        String leader = factory.findLeader();
        RaftNode leaderNode = factory.getNode(leader);
        long leaderLastIndex = leaderNode.getLastLogIndex();
        long leaderCommitIndex = leaderNode.getCommitIndex();
        
        logger.info("Leader {}: lastLogIndex={}, commitIndex={}", leader, leaderLastIndex, leaderCommitIndex);
        
        for (RaftNode node : factory.getNodes().values()) {
            if (node.getNodeId().equals(leader)) continue;
            
            logger.info("Follower {}: lastLogIndex={}, commitIndex={}, lastApplied={}",
                    node.getNodeId(), node.getLastLogIndex(), node.getCommitIndex(), node.getLastApplied());
        }
        
        for (int i = 0; i < 10; i++) {
            ClientResponse resp = client.get("key" + i);
            assertTrue(resp.isSuccess(), "Get key" + i + " should succeed");
            assertNotNull(resp.getValue(), "Value should not be null");
            assertEquals("value" + i, new String(resp.getValue()), "Value should match");
        }
        
        factory.printStatus();
    }
    
    @Test
    @Order(5)
    void testReadIndexLinearizableRead() throws Exception {
        logger.info("=== Test: ReadIndex Linearizable Read ===");
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
        
        RaftClient client = new RaftClient("client3", nodeIds, factory.getNodes());
        
        client.put("read-key", "read-value");
        Thread.sleep(200);
        
        String leader = factory.findLeader();
        RaftNode leaderNode = factory.getNode(leader);
        
        ClientRequest readRequest = new ClientRequest(
            "client3", 2, ClientOperation.GET, "read-key", null
        );
        
        ClientResponse readResp = leaderNode.handleClientRequest(readRequest);
        assertTrue(readResp.isSuccess(), "ReadIndex should succeed");
        assertNotNull(readResp.getValue(), "Value should not be null");
        assertEquals("read-value", new String(readResp.getValue()), "Value should match");
        
        logger.info("ReadIndex result: key={}, value={}", "read-key", new String(readResp.getValue()));
        
        long commitIndex = leaderNode.getCommitIndex();
        long lastApplied = leaderNode.getLastApplied();
        logger.info("After ReadIndex: commitIndex={}, lastApplied={}", commitIndex, lastApplied);
        
        assertTrue(lastApplied >= commitIndex, "lastApplied should catch up to commitIndex for linearizable read");
        
        factory.printStatus();
    }
}
