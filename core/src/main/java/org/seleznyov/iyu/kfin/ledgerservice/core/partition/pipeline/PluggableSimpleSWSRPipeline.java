package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

public interface PluggableSimpleSWSRPipeline extends Pipeline {

    SimpleSWSRRingBufferHandler plugRingBufferHandler();

    RingBufferStamper plugRingBufferStamper();

}
