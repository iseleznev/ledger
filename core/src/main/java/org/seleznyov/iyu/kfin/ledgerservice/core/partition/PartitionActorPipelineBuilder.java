package org.seleznyov.iyu.kfin.ledgerservice.core.partition;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.RingBufferConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.SWSRRingBufferConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;

import java.lang.foreign.Arena;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;

public class PartitionActorPipelineBuilder {

    private final Arena partitionRingBufferArena;

    public PartitionActorPipelineBuilder andSWSRRingBuffer(SWSRRingBufferConfiguration ringBufferConfiguration, int recordSize) {
        final SWSRRingBufferHandler swsrRingBufferHandler = new SWSRRingBufferHandler(
            partitionRingBufferArena.allocate(ringBufferConfiguration.recordsCount() * recordSize, CPU_CACHE_LINE_SIZE),
            true,
            true
        );
        return this;
    }

    public PartitionActorPipelineBuilder andRingBufferProcessor(RingBufferConfiguration ringBufferConfiguration) {
    }

}
