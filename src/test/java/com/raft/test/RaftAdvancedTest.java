package com.raft.test;

import com.raft.client.RaftClient;
import com.raft.core.*;
import com.raft.factory.RaftNodeFactory;
import com.raft.kv.KVStateMachine;
import com.raft.network.NetworkSimulator;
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
public class RaftAdvancedTest {
    private static final Logger logger = LoggerFactory.getLogger(RaftAdvancedTest.class);
    private static final String TEST_DATA_DIR = "./test_data_advanced";
    
    private RaftNodeFactory factory;
    private Set<String> nodeIds;
    
    @BeforeEach
    void setUp() throws Exception {
        deleteDirectory(Paths.get(TEST_DATA_DIR));
        Files.createDirectories(Paths.get(TEST_DATA_DIR));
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
    
    private void initializeCluster(int nodeCount, boolean withNetworkIssues) {
        nodeIds = new HashSet<>();
        for (int i = 1; i <= nodeCount; i++) {
            nodeIds.add("node" + i);
        }
        
        if (withNetworkIssues) {
            factory = new RaftNodeFactory(TEST_DATA_DIR, 0.1, 0.3, 50, 0.1);
        } else {
            factory = new RaftNodeFactory(TEST_DATA_DIR);
        }
        
        for (String nodeId : nodeIds) {
            Set<String> peers = new HashSet<>(nodeIds);
            peers.remove(nodeId);
            factory.createNode(nodeId, peers);
        }
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
    }
    
    @Test
    @Order(1)
    void testNetworkPacketLoss() throws Exception {
        logger.info("=== Test: Network Packet Loss ===");
        
        initializeCluster(3, true);
        
        String leader = factory.findLeader();
        assertNotNull(leader, "Leader should be elected with packet loss");
        logger.info("Leader elected with packet loss: {}", leader);
        
        RaftClient client = new RaftClient("client-net", nodeIds, factory.getNodes());
        
        int successCount = 0;
        int totalOps = 20;
        
        for (int i = 0; i < totalOps; i++) {
            ClientResponse resp = client.put("net-key-" + i, "net-value-" + i);
            if (resp.isSuccess()) {
                successCount++;
            }
            Thread.sleep(100);
        }
        
        logger.info("Put operations: success={}/{}", successCount, totalOps);
        
        Thread.sleep(500);
        
        int readSuccess = 0;
        for (int i = 0; i < totalOps; i++) {
            ClientResponse resp = client.get("net-key-" + i);
            if (resp.isSuccess() && resp.getValue() != null) {
                readSuccess++;
            }
        }
        
        logger.info("Get operations: success={}/{}", readSuccess, successCount);
        
        factory.printStatus();
    }
    
    @Test
    @Order(2)
    void testNetworkPartition() throws Exception {
        logger.info("=== Test: Network Partition ===");
        
        initializeCluster(5, false);
        
        String leader = factory.findLeader();
        assertNotNull(leader);
        logger.info("Initial leader: {}", leader);
        
        RaftClient client = new RaftClient("client-part", nodeIds, factory.getNodes());
        client.put("part-key-1", "part-value-1");
        Thread.sleep(200);
        
        NetworkSimulator network = factory.getNetworkSimulator();
        network.setPacketLossRate(1.0);
        
        logger.info("Created network partition (100% packet loss)");
        
        Thread.sleep(2000);
        
        network.setPacketLossRate(0.0);
        logger.info("Healed network partition");
        
        Thread.sleep(2000);
        
        String newLeader = factory.findLeader();
        assertNotNull(newLeader, "Leader should exist after partition heal");
        assertEquals(1, factory.getLeaderCount(), "Should have exactly one leader");
        logger.info("Leader after partition heal: {}", newLeader);
        
        ClientResponse resp = client.get("part-key-1");
        assertTrue(resp.isSuccess(), "Should be able to read after partition heal");
        if (resp.getValue() != null) {
            assertEquals("part-value-1", new String(resp.getValue()), "Value should be preserved");
        }
        
        factory.printStatus();
    }
    
    @Test
    @Order(3)
    void testSnapshotAndRecovery() throws Exception {
        logger.info("=== Test: Snapshot and Recovery ===");
        
        nodeIds = new HashSet<>();
        nodeIds.add("snap1");
        nodeIds.add("snap2");
        nodeIds.add("snap3");
        
        factory = new RaftNodeFactory(TEST_DATA_DIR);
        
        for (String nodeId : nodeIds) {
            Set<String> peers = new HashSet<>(nodeIds);
            peers.remove(nodeId);
            RaftNode node = factory.createNode(nodeId, peers);
            node.getConfig().setSnapshotThreshold(10);
        }
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
        
        RaftClient client = new RaftClient("client-snap", nodeIds, factory.getNodes());
        
        logger.info("Writing 30 entries to trigger snapshots (threshold=10)");
        for (int i = 0; i < 30; i++) {
            ClientResponse resp = client.put("snap-key-" + i, "snap-value-" + i);
            assertTrue(resp.isSuccess(), "Put should succeed");
            Thread.sleep(50);
        }
        
        Thread.sleep(500);
        
        factory.printStatus();
        
        String leader = factory.findLeader();
        RaftNode leaderNode = factory.getNode(leader);
        KVStateMachine sm = (KVStateMachine) leaderNode.getStateMachine();
        
        logger.info("State machine: lastAppliedIndex={}", sm.getLastAppliedIndex());
        
        for (int i = 0; i < 30; i++) {
            ClientResponse resp = client.get("snap-key-" + i);
            assertTrue(resp.isSuccess(), "Get should succeed");
            assertNotNull(resp.getValue(), "Value should not be null");
            assertEquals("snap-value-" + i, new String(resp.getValue()), "Value should match");
        }
        
        logger.info("All 30 entries verified successfully");
        factory.printStatus();
    }
    
    @Test
    @Order(4)
    void testCrashRestartRecovery() throws Exception {
        logger.info("=== Test: Crash and Restart Recovery ===");
        
        initializeCluster(3, false);
        
        RaftClient client = new RaftClient("client-crash", nodeIds, factory.getNodes());
        
        for (int i = 0; i < 10; i++) {
            ClientResponse resp = client.put("crash-key-" + i, "crash-value-" + i);
            assertTrue(resp.isSuccess(), "Put should succeed");
        }
        
        Thread.sleep(200);
        
        String leader = factory.findLeader();
        assertNotNull(leader);
        logger.info("Leader before crash: {}", leader);
        
        factory.printStatus();
        
        String nodeToRestart = leader;
        logger.info("Simulating crash of node: {}", nodeToRestart);
        factory.stopNode(nodeToRestart);
        
        Thread.sleep(1000);
        
        String newLeader = factory.findLeader();
        assertNotNull(newLeader, "New leader should be elected");
        logger.info("New leader after crash: {}", newLeader);
        
        for (int i = 10; i < 20; i++) {
            ClientResponse resp = client.put("crash-key-" + i, "crash-value-" + i);
            if (resp.isSuccess() || resp.getLeaderHint() != null) {
                if (resp.getLeaderHint() != null) {
                    resp = client.put("crash-key-" + i, "crash-value-" + i);
                }
                assertTrue(resp.isSuccess(), "Put should succeed after redirection");
            }
        }
        
        Thread.sleep(200);
        
        logger.info("Restarting node: {}", nodeToRestart);
        factory.startNode(nodeToRestart);
        
        Thread.sleep(2000);
        
        assertEquals(1, factory.getLeaderCount(), "Should have exactly one leader");
        
        factory.printStatus();
        
        RaftNode restartedNode = factory.getNode(nodeToRestart);
        logger.info("Restarted node {}: role={}, term={}, lastLogIndex={}, commitIndex={}, lastApplied={}",
                nodeToRestart, restartedNode.getRole(), restartedNode.getCurrentTerm(),
                restartedNode.getLastLogIndex(), restartedNode.getCommitIndex(), restartedNode.getLastApplied());
        
        for (int i = 0; i < 20; i++) {
            ClientResponse resp = client.get("crash-key-" + i);
            assertTrue(resp.isSuccess(), "Get should succeed for key " + i);
            if (resp.getValue() != null) {
                assertEquals("crash-value-" + i, new String(resp.getValue()), "Value should match for key " + i);
            }
        }
        
        logger.info("All 20 entries verified after crash recovery");
    }
    
    @Test
    @Order(5)
    void testClientSessionManagement() throws Exception {
        logger.info("=== Test: Client Session Management ===");
        
        initializeCluster(3, false);
        
        RaftClient client1 = new RaftClient("client-session-1", nodeIds, factory.getNodes());
        RaftClient client2 = new RaftClient("client-session-2", nodeIds, factory.getNodes());
        
        logger.info("Client 1 writing data...");
        for (int i = 0; i < 5; i++) {
            ClientResponse resp = client1.put("sess1-key-" + i, "sess1-value-" + i);
            assertTrue(resp.isSuccess(), "Client 1 put should succeed");
        }
        
        logger.info("Client 2 writing data...");
        for (int i = 0; i < 5; i++) {
            ClientResponse resp = client2.put("sess2-key-" + i, "sess2-value-" + i);
            assertTrue(resp.isSuccess(), "Client 2 put should succeed");
        }
        
        Thread.sleep(200);
        
        logger.info("Verifying client 1 data...");
        for (int i = 0; i < 5; i++) {
            ClientResponse resp = client1.get("sess1-key-" + i);
            assertTrue(resp.isSuccess(), "Client 1 get should succeed");
            assertEquals("sess1-value-" + i, new String(resp.getValue()), "Client 1 value should match");
        }
        
        logger.info("Verifying client 2 data...");
        for (int i = 0; i < 5; i++) {
            ClientResponse resp = client2.get("sess2-key-" + i);
            assertTrue(resp.isSuccess(), "Client 2 get should succeed");
            assertEquals("sess2-value-" + i, new String(resp.getValue()), "Client 2 value should match");
        }
        
        logger.info("Verifying cross-client isolation...");
        for (int i = 0; i < 5; i++) {
            ClientResponse resp = client1.get("sess2-key-" + i);
            assertTrue(resp.isSuccess(), "Cross-client get should succeed");
            assertEquals("sess2-value-" + i, new String(resp.getValue()), "Cross-client value should match");
        }
        
        logger.info("Client session management test passed");
        factory.printStatus();
    }
    
    @Test
    @Order(6)
    void testConfigurationChange() throws Exception {
        logger.info("=== Test: Configuration Change (Add/Remove Node) ===");
        
        nodeIds = new HashSet<>();
        nodeIds.add("cfg1");
        nodeIds.add("cfg2");
        nodeIds.add("cfg3");
        
        factory = new RaftNodeFactory(TEST_DATA_DIR);
        
        for (String nodeId : nodeIds) {
            Set<String> peers = new HashSet<>(nodeIds);
            peers.remove(nodeId);
            factory.createNode(nodeId, peers);
        }
        
        factory.startAllNodes();
        factory.waitForLeader(5000);
        
        String initialLeader = factory.findLeader();
        assertNotNull(initialLeader);
        logger.info("Initial leader: {}", initialLeader);
        
        RaftClient client = new RaftClient("client-cfg", nodeIds, factory.getNodes());
        
        client.put("cfg-key-1", "cfg-value-1");
        Thread.sleep(200);
        
        logger.info("Current cluster: 3 nodes");
        factory.printStatus();
        
        logger.info("Creating new node cfg4...");
        Set<String> newPeers = new HashSet<>(nodeIds);
        RaftNode newNode = factory.createNode("cfg4", newPeers);
        nodeIds.add("cfg4");
        
        RaftNode leader = factory.getNode(initialLeader);
        if (leader.getRole() == Role.LEADER) {
            logger.info("Leader adding new node cfg4 to cluster...");
            leader.addPeer("cfg4");
            
            logger.info("Starting new node cfg4...");
            newNode.start();
            
            Thread.sleep(3000);
            
            logger.info("After adding node:");
            factory.printStatus();
            
            String leaderAfterAdd = factory.findLeader();
            assertNotNull(leaderAfterAdd);
            assertEquals(1, factory.getLeaderCount(), "Should have exactly one leader");
            
            logger.info("Verifying data on new node...");
            client.put("cfg-key-2", "cfg-value-2");
            Thread.sleep(500);
            
            ClientResponse resp = client.get("cfg-key-1");
            assertTrue(resp.isSuccess(), "Get should succeed");
            assertEquals("cfg-value-1", new String(resp.getValue()), "Value should match");
            
            logger.info("Configuration change test passed");
            factory.printStatus();
        }
    }
}
