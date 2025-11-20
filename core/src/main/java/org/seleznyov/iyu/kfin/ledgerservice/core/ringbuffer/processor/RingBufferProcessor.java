package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

import java.lang.foreign.MemorySegment;

public interface RingBufferProcessor {

    long processOffset();

    void processOffset(long processOffset);

    int beforeBatchProcessGap();

    long process(
        MemorySegment processMemorySegment,
        RingBufferHandler targetRingBufferHandler,
        long processOffset,
        long stampOffset,
        int processSize,
        long walSequenceId,
        long stateSequenceId
    );
}
