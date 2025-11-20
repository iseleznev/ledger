package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

public interface PluggableSWSRPipeline extends Pipeline {

    SWSRRingBufferHandler plugRingBufferHandler();

    RingBufferStamper plugRingBufferStamper();

    void producer(SequenceIdRingBufferProcessor ringBufferProcessor);
    void consumer(SequenceIdRingBufferProcessor ringBufferProcessor);
}
