package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer.MemoryCopyRingBufferDataTransformer;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.writer.SWSRRingBufferWriter;

import java.lang.foreign.MemorySegment;

public class PipelineSWSRStripeEventLoopProcessor implements RingBufferProcessor {

    private static final int BEFORE_BATCH_OPERATION_GAP = 0;

    private final PipelineSWSRRingBufferHandler[] ringBufferHandlers;
    private final MemoryCopyRingBufferDataTransformer memoryCopyTransformer;
    private final SWSRRingBufferWriter ringBufferWriter;
    private final int writeAttempts;
    int stripeIndex = 0;

    public PipelineSWSRStripeEventLoopProcessor(
        PipelineSWSRRingBufferHandler[] ringBufferHandlers,
        int writeAttempts
    ) {
        this.ringBufferHandlers = ringBufferHandlers;
        this.memoryCopyTransformer = new MemoryCopyRingBufferDataTransformer();
        this.ringBufferWriter = new SWSRRingBufferWriter();
        this.writeAttempts = writeAttempts;
    }

    @Override
    public long processOffset() {
        throw new UnsupportedOperationException("Not supported for pipeline ring buffer processor.");
    }

    @Override
    public void processOffset(long processOffset) {
        throw new UnsupportedOperationException("Not supported for pipeline ring buffer processor.");
    }

    @Override
    public int beforeBatchProcessGap() {
        return BEFORE_BATCH_OPERATION_GAP;
    }

    @Override
    public long process(
        MemorySegment memorySegment,
        RingBufferHandler targetRingBuffer,
        long processOffset,
        long stampOffset,
        int processSize,
        long walSequenceId,
        long snapshotId
    ) {
        final RingBufferHandler stripeRingBufferHandler = ringBufferHandlers[stripeIndex];

        final long copied = ringBufferWriter.write(
            memorySegment,
            processOffset,
            stripeRingBufferHandler,
            memoryCopyTransformer,
            walSequenceId,
            snapshotId,
            writeAttempts
        );

        stripeIndex++;
        if (stripeIndex >= ringBufferHandlers.length) {
            stripeIndex = 0;
        }
        return copied;
    }
}
