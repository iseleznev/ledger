package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

public interface EventLoopRingBufferSelector {
    RingBufferHandler ringBuffer(RingBufferHandler sourceRingBuffer, RingBufferHandler[] targetRingBufferHandlers, long processOffset);
}
