package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.MemoryCopyRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer.MemoryCopyRingBufferDataTransformer;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.writer.SWSRRingBufferWriter;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils.partitionNumber;

public class SWSREventLoopByHashProcessor implements RingBufferProcessor {

    private static final int BEFORE_BATCH_OPERATION_GAP = 0;

    private final SWSRRingBufferHandler[] ringBufferHandlers;
    private final MemoryCopyRingBufferDataTransformer ringBufferTransformer;
    private final SWSRRingBufferWriter ringBufferWriter;
    private final int writeAttempts;
    int accountIdOffset = 0;

    public SWSREventLoopByHashProcessor(
        SWSRRingBufferHandler[] ringBufferHandlers,
        int writeAttempts
    ) {
        this.ringBufferHandlers = ringBufferHandlers;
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

    public void ringBufferHandler(int partitionNumber, SWSRRingBufferHandler ringBufferHandler) {
        this.ringBufferHandlers[partitionNumber] = ringBufferHandler;
    }

    public void accountIdOffset(int offset) {
        this.accountIdOffset = offset;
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
        final long accountIdMsb = processMemorySegment.get(ValueLayout.JAVA_LONG, processOffset + accountIdOffset);
        final long accountIdLsb = processMemorySegment.get(ValueLayout.JAVA_LONG, processOffset + accountIdOffset + ValueLayout.JAVA_LONG.byteSize());
        final UUID accountId = new UUID(accountIdMsb, accountIdLsb);
        final int partitionNumber = partitionNumber(accountId, ringBufferHandlers.length);
        final SWSRRingBufferHandler ringBufferHandler = ringBufferHandlers[partitionNumber];

        return ringBufferWriter.write(
            processMemorySegment,
            processOffset,
            ringBufferHandler,
            ringBufferTransformer,
            walSequenceId,
            snapshotId,
            writeAttempts
        );
    }
}
