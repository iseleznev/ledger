package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

public interface PluggablePipelineSWSRPipeline extends Pipeline {

    PipelineSWSRRingBufferHandler consumeRingBufferHandler();

    RingBufferStamper produceRingBufferStamper();

}
