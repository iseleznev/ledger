package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

public interface PluggablePipeline extends Pipeline {

    void producer(SequenceIdRingBufferProcessor ringBufferProcessor);
    void consumer(SequenceIdRingBufferProcessor ringBufferProcessor);
}
