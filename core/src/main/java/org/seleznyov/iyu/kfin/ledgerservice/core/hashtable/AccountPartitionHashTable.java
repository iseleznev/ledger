package org.seleznyov.iyu.kfin.ledgerservice.core.hashtable;

import java.lang.foreign.MemorySegment;
import java.util.UUID;

/**
 * Interface for account partition hash table implementations.
 * Provides offset-based operations on memory-mapped data structures using MemorySegment.
 * All methods work with memory offsets rather than POJOs.
 */
public interface AccountPartitionHashTable {

    MemorySegment memorySegment();

    void commitBalance(long accountOffset);

    /**
     * Copy account state from hash table to target memory segment
     */
    void copyAccountState(MemorySegment targetMemorySegment, long accountOffset, long targetOffset);

    /**
     * Set committed table ordinal sequence
     */
    void committedTableOrdinal(long tableOrdinal);

    /**
     * Set current table ordinal sequence
     */
    void currentTableOrdinal(long tableOrdinal);

    void lastSnapshotCount(long currentOffset, long lastSnapshotCount);

    long lastSnapshotCount(long currentOffset);

    void lastSnapshotNanos(long currentOffset, long lastSnapshotNanos);

    long lastSnapshotNanos(long currentOffset);

    /**
     * Increment and return current table ordinal sequence
     */
    long currentTableOrdinalForward();

    /**
     * Get current table ordinal sequence
     */
    long currentTableOrdinal();

    /**
     * Get committed table ordinal sequence
     */
    long committedTableOrdinal();

    /**
     * Put account with all fields into hash table
     * @return memory offset of the account entry
     */
    long put(UUID accountId, long balance, UUID entryRecordId, long ordinal, long count);

    /**
     * Put account with all fields into hash table (using entry record ID parts)
     * @return memory offset of the account entry
     */
    long put(UUID accountId, long balance, long entryRecordIdMsb, long entryRecordIdLsb, long ordinal, long count);

    long put(UUID accountId);

    /**
     * Update account fields at given offset
     */
    void update(long currentOffset, long balance, long entryRecordIdMsb, long entryRecordIdLsb, long ordinal, long count);

    /**
     * Update current ordinal sequence at given offset
     */
    void updateAccountTableCurrentOrdinal(long currentOffset, long currentOrdinalSequence);

    /**
     * Increment and update current ordinal sequence at given offset
     */
    void updateAccountTableCurrentOrdinalForward(long currentOffset);

    /**
     * Update staged amount at given offset
     */
    void updateStagedAmount(long currentOffset, long stagedAmount);

    /**
     * Increase staged amount by delta at given offset
     */
    void increaseStagedAmount(long currentOffset, long increaseStagedAmount);

    long getStagedAmount(long currentOffset);

    /**
     * Update balance at given offset
     */
    void updateBalance(long currentOffset, long balance);

    /**
     * Increase balance by delta at given offset
     */
    void increaseBalance(long currentOffset, long increaseAmount);

    long increaseCount(long currentOffset);

    /**
     * Update ordinal at given offset
     */
    void updateOrdinal(long currentOffset, long ordinal);

    /**
     * Update count at given offset
     */
    void updateCount(long currentOffset, long count);

    /**
     * Update entry record ID at given offset (using MSB and LSB parts)
     */
    void updateEntryRecordId(long currentOffset, long entryRecordIdMsb, long entryRecordIdLsb);

    /**
     * Update entry record ID and ordinal at given offset (using MSB and LSB parts)
     */
    void updateEntryRecordIdWithOrdinal(long currentOffset, long entryRecordIdMsb, long entryRecordIdLsb, long ordinal);

    /**
     * Update entry record ID at given offset
     */
    void updateEntryRecordId(long currentOffset, UUID entryRecordId);

    /**
     * Update entry record ID and ordinal at given offset
     */
    void updateEntryRecordId(long currentOffset, UUID entryRecordId, long ordinal);

    /**
     * Get memory offset for account key
     * @return memory offset or -1 if not found
     */
    long getOffset(UUID key);

    /**
     * Get balance for account key (with staged amount applied if needed)
     * @return balance or -1 if not found
     */
    long getBalance(UUID key);

    /**
     * Get account rate at given offset
     */
    short getAccountRate(long offset);

    /**
     * Get balance at given offset (with staged amount applied if needed)
     */
    long getBalance(long offset);

    /**
     * Get ordinal for account key
     * @return ordinal or -1 if not found
     */
    long getOrdinal(UUID key);

    /**
     * Get ordinal at given offset
     */
    long getOrdinal(long offset);

    /**
     * Get entry record ID at given offset
     * @return entry record ID UUID
     */
    UUID getEntryRecordId(long offset);

    /**
     * Get entry record ID MSB (most significant bits) at given offset
     */
    long getEntryRecordIdMsb(long offset);

    /**
     * Get entry record ID LSB (least significant bits) at given offset
     */
    long getEntryRecordIdLsb(long offset);

    long getAccountTableOrdinal(long offset);

    /**
     * Increment and return ordinal at given offset
     */
    long ordinalForward(long offset);

    UUID entryRecordIdForward(long offset);

    /**
     * Get count for account key
     * @return count or -1 if not found
     */
    long getCount(UUID key);

    /**
     * Get count at given offset
     */
    long getCount(long offset);

    /**
     * Increment and return count at given offset
     */
    long countForward(long offset);

    /**
     * Remove account by key
     * @return true if removed, false if not found
     */
    boolean remove(UUID key);

    /**
     * Get current load factor
     */
    double loadFactor();

    /**
     * Get current size (number of entries)
     */
    int size();

    /**
     * Get current capacity
     */
    int capacity();

    /**
     * Get average probe length for statistics
     */
    double averageProbeLength();

    /**
     * Get maximum probe length for statistics
     */
    int maxProbeLength();

    /**
     * Get statistics string
     */
    String getStats();

    /**
     * Check if cleanup is needed
     */
    boolean needsCleanup();

    /**
     * Perform cleanup (remove deleted entries)
     */
    void cleanup();
}
