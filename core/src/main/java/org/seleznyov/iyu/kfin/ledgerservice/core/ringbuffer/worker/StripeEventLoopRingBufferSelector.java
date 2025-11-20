package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

import java.lang.foreign.ValueLayout;

import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils.partitionNumber;

public class StripeEventLoopRingBufferSelector implements EventLoopRingBufferSelector {

    private int stripeIndex;

    public StripeEventLoopRingBufferSelector(int initialStripeIndex) {
        this.stripeIndex = initialStripeIndex;
    }

    public StripeEventLoopRingBufferSelector() {
        this(0);
    }

    @Override
    public RingBufferHandler ringBuffer(RingBufferHandler sourceRingBuffer, RingBufferHandler[] targetRingBufferHandlers, long processOffset) {
        final RingBufferHandler ringBufferHandler = targetRingBufferHandlers[stripeIndex];
        stripeIndex++;
        if (stripeIndex >= targetRingBufferHandlers.length) {
            stripeIndex = 0;
        }
        return ringBufferHandler;
    }
}
