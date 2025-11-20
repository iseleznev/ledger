package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

import java.lang.foreign.ValueLayout;

import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils.partitionNumber;

public class HashBasedEventLoopRingBufferSelector implements EventLoopRingBufferSelector {

    private final long accountIdMsbOffset;
    private final long accountIdLsbOffset;

    public HashBasedEventLoopRingBufferSelector(long accountIdMsbOffset, long accountIdLsbOffset) {
        this.accountIdMsbOffset = accountIdMsbOffset;
        this.accountIdLsbOffset = accountIdLsbOffset;
    }

    @Override
    public RingBufferHandler ringBuffer(RingBufferHandler sourceRingBuffer, RingBufferHandler[] targetRingBufferHandlers, long processOffset) {
        final long accountIdMsb = sourceRingBuffer.memorySegment().get(ValueLayout.JAVA_LONG, processOffset + accountIdMsbOffset);
        final long accountIdLsb = sourceRingBuffer.memorySegment().get(ValueLayout.JAVA_LONG, processOffset + accountIdLsbOffset);

        final int partitionNumber = partitionNumber(accountIdMsb, accountIdLsb, targetRingBufferHandlers.length);

        return targetRingBufferHandlers[partitionNumber];
    }
}
