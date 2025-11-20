package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommitConfirmOffsetConstants.*;

public class CommitConfirmRingBufferTransformer implements RingBufferDataTransformer {

    private static final int LONG_SIZE = 8;

    @Override
    public long transformData(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset, long availableSize, long walSequenceId, long snapshotId) {
        if (availableSize < COMMIT_CONFIRM_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer to stamp entry record");
        }
        targetMemorySegment.set(
            COMMIT_CONFIRM_PARTITION_HASH_TABLE_COMMIT_ORDINAL_TYPE,
            targetOffset + COMMIT_CONFIRM_PARTITION_HASH_TABLE_COMMIT_ORDINAL_OFFSET,
            snapshotId
        );
        return COMMIT_CONFIRM_SIZE;
    }

    @Override
    public int sourceRecordSize() {
        return LONG_SIZE;
    }

    @Override
    public int targetRecordSize() {
        return COMMIT_CONFIRM_SIZE;
    }
}
