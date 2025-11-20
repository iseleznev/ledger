package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import java.lang.foreign.MemorySegment;

public interface RingBufferDataTransformer {

    long transformData(
        MemorySegment sourceMemorySegment,
        MemorySegment targetMemorySegment,
        long sourceOffset,
        long targetOffset,
        long availableSize,
        long walSequenceId,
        long snapshotId
    );

    int sourceRecordSize();

    int targetRecordSize();
}
