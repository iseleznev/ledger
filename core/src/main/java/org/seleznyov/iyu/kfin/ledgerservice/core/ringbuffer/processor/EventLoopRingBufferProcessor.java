package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer.MemoryCopyRingBufferDataTransformer;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.writer.SWSRRingBufferWriter;

import java.lang.foreign.MemorySegment;

public class EventLoopRingBufferProcessor implements RingBufferProcessor {

    private static final int BEFORE_BATCH_OPERATION_GAP = 0;

    private final MemoryCopyRingBufferDataTransformer ringBufferTransformer;
    private final SWSRRingBufferWriter ringBufferWriter;
    private final int writeAttempts;

    public EventLoopRingBufferProcessor(int writeAttempts) {
        this.ringBufferTransformer = new MemoryCopyRingBufferDataTransformer();
        this.ringBufferWriter = new SWSRRingBufferWriter();
        this.writeAttempts = writeAttempts;
    }

    @Override
    public long processOffset() {
        throw new UnsupportedOperationException("Not supported for pipeline ring buffer processor.");
    }

    @Override
    public int beforeBatchProcessGap() {
        return BEFORE_BATCH_OPERATION_GAP;
    }

    @Override
    public void processOffset(long processOffset) {
        throw new UnsupportedOperationException("Not supported for pipeline ring buffer processor.");
    }

    @Override
    public long process(
        MemorySegment processMemorySegment,
        RingBufferHandler targetRingBufferHandler,
        long processOffset,
        long stampOffset,
        int processSize,
        long walSequenceId,
        long snapshotId
    ) {
        return ringBufferWriter.write(
            processMemorySegment,
            processOffset,
            targetRingBufferHandler,
            ringBufferTransformer,
            walSequenceId,
            snapshotId,
            writeAttempts
        );
    }
}
