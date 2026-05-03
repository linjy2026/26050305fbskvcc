package com.raft.core;

import com.raft.core.rpc.InstallSnapshotRequest;

public interface StateMachine {
    void apply(LogEntry entry);
    byte[] getSnapshot();
    void installSnapshot(InstallSnapshotRequest request);
    void applySnapshot(byte[] snapshotData);
}
