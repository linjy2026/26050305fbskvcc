package com.raft.core;

import java.util.List;

public interface LogManager {
    LogEntry getEntry(long index);
    List<LogEntry> getEntries(long fromIndex, long toIndex);
    long appendEntry(LogEntry entry);
    long appendEntries(List<LogEntry> entries);
    void truncateFrom(long index);
    void truncateBefore(long index);
    long getLastLogIndex();
    long getLastLogTerm();
    long getFirstLogIndex();
}
