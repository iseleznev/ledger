package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SimpleSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.MemoryCopyRingBufferStamper;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils.partitionNumber;

public class SimpleSWSREventLoopByPartitionProcessor implements RingBufferProcessor {

    private static final int BEFORE_BATCH_OPERATION_GAP = 0;

    private final SimpleSWSRRingBufferHandler[] ringBufferHandlers;
    private final MemoryCopyRingBufferStamper memoryCopyStamper;
    private final int writeAttempts;
    int accountIdOffset = 0;

    public SimpleSWSREventLoopByPartitionProcessor(
        SimpleSWSRRingBufferHandler[] ringBufferHandlers,
        MemoryCopyRingBufferStamper memoryCopyStamper,
        int writeAttempts
    ) {
        this.ringBufferHandlers = ringBufferHandlers;
        this.memoryCopyStamper = memoryCopyStamper;
        this.writeAttempts = writeAttempts;
    }

    @Override
    public long processOffset() {
        throw new UnsupportedOperationException("Not supported for pipeline ring buffer processor.");
    }

    @Override
    public int beforeBatchOperationGap() {
        return BEFORE_BATCH_OPERATION_GAP;
    }

    public void ringBufferHandler(int partitionNumber, SimpleSWSRRingBufferHandler ringBufferHandler) {
        this.ringBufferHandlers[partitionNumber] = ringBufferHandler;
    }

    public void accountIdOffset(int offset) {
        this.accountIdOffset = offset;
    }

    @Override
    public long process(MemorySegment memorySegment, long processOffset, long processSize, long walSequenceId, long stateSequenceId) {
        final long accountIdMsb = memorySegment.get(ValueLayout.JAVA_LONG, processOffset + accountIdOffset);
        final long accountIdLsb = memorySegment.get(ValueLayout.JAVA_LONG, processOffset + accountIdOffset + ValueLayout.JAVA_LONG.byteSize());
        final UUID accountId = new UUID(accountIdMsb, accountIdLsb);
        final int partitionNumber = partitionNumber(accountId, ringBufferHandlers.length);
        final SimpleSWSRRingBufferHandler ringBufferHandler = ringBufferHandlers[partitionNumber];
        memoryCopyStamper.sourceOffset(processOffset);
        final boolean stamped = ringBufferHandler.tryStampForward(memoryCopyStamper, writeAttempts);
        if (!stamped) {
            return -1;
        }
        return 0;
    }
}
