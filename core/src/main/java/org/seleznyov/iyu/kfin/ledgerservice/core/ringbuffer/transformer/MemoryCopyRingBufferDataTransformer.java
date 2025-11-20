package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import java.lang.foreign.MemorySegment;

public class MemoryCopyRingBufferDataTransformer implements RingBufferDataTransformer {

    @Override
    public long transformData(
        MemorySegment sourceMemorySegment,
        MemorySegment targetMemorySegment,
        long sourceOffset,
        long targetOffset,
        long availableSize,
        long walSequenceId,
        long snapshotId
    ) {
        MemorySegment.copy(
            sourceMemorySegment,
            sourceOffset,
            targetMemorySegment,
            targetOffset,
            availableSize
        );
        return availableSize;
    }

    @Override
    public int sourceRecordSize() {
        return 0;
    }

    @Override
    public int targetRecordSize() {
        return 0;
    }
}
