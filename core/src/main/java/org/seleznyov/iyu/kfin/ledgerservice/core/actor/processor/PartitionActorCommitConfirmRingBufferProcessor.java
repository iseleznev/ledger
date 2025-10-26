package org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.AccountPartitionHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommitConfirmOffsetConstants.COMMIT_CONFIRM_PARTITION_HASH_TABLE_COMMIT_ORDINAL_OFFSET;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommitConfirmOffsetConstants.COMMIT_CONFIRM_PARTITION_HASH_TABLE_COMMIT_ORDINAL_TYPE;

public class PartitionActorCommitConfirmRingBufferProcessor implements RingBufferProcessor {

    private final LedgerConfiguration ledgerConfiguration;
    private final AccountPartitionHashTable accountsPartitionHashTable;

    public PartitionActorCommitConfirmRingBufferProcessor(
        LedgerConfiguration ledgerConfiguration,
        AccountPartitionHashTable accountsPartitionHashTable
    ) {
        this.ledgerConfiguration = ledgerConfiguration;
        this.accountsPartitionHashTable = accountsPartitionHashTable;
    }

    @Override
    public long processOffset() {
        return 0;
    }

    @Override
    public int beforeBatchOperationGap() {
        return 0;
    }

    @Override
    public long process(MemorySegment memorySegment, long processOffset, long processSize, long walSequenceId, long stateSequenceId) {
        long processed = 0;
        if (processSize >= 0) {
            final long commitTableOrdinal = memorySegment.get(COMMIT_CONFIRM_PARTITION_HASH_TABLE_COMMIT_ORDINAL_TYPE, processOffset + COMMIT_CONFIRM_PARTITION_HASH_TABLE_COMMIT_ORDINAL_OFFSET);
            accountsPartitionHashTable.committedTableOrdinal(commitTableOrdinal);
        }
        return processed;
    }
}
