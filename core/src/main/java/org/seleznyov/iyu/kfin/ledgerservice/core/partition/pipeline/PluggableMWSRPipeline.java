package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

public interface PluggableMWSRPipeline extends Pipeline {

    MWSRRingBufferHandler plugRingBufferHandler();

    RingBufferStamper plugRingBufferStamper();

}
