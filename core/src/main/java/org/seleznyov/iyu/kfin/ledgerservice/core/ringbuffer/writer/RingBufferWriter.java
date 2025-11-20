package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.writer;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer.RingBufferDataTransformer;

import java.lang.foreign.MemorySegment;

public interface RingBufferWriter {

    long write(
        MemorySegment sourceMemorySegment,
        long sourceOffset,
        RingBufferHandler ringBufferHandler,
        RingBufferDataTransformer dataTransformer,
        long walSequenceId,
        long snapshotId,
        int maxAttempts
    );
}
