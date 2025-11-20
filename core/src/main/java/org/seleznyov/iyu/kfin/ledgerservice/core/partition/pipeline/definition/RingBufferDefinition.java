package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.util.List;

public record RingBufferDefinition(
    int index,
    RecommendedEventLoopDistributeStrategy distributeStrategy,
    int batchSize,
    long bufferSize,
    int recordSize,
    int maxIdleSpins,
    long parkNanos,
    int metricsCollectionIterations,
    long metricsCollectionIntervalNanos,
    long accountIdMsbOffset,
    long accountIdLsbOffset,
    long eventLoopBufferSize,
    long eventLoopBatchSize,

    List<RingBufferDefinition> previousDefinitions,
    List<RingBufferDefinition> nextDefinitions,
    RingBufferProcessor ringBufferProcessor
) {

    public static RingBufferDefinition next(
        RingBufferDefinition sourceRingBuffer,
        RecommendedEventLoopDistributeStrategy distributeStrategy,
        int batchSize,
        long bufferSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos,
        int metricsCollectionIterations,
        long metricsCollectionIntervalNanos,
        long accountIdMsbOffset,
        long accountIdLsbOffset,
        long eventLoopBufferSize,
        long eventLoopBatchSize,
        RingBufferProcessor ringBufferProcessor,
        int index
    ) {
        return new RingBufferDefinition(
            index,
            distributeStrategy,
            batchSize,
            bufferSize,
            recordSize,
            maxIdleSpins,
            parkNanos,
            metricsCollectionIterations,
            metricsCollectionIntervalNanos,
            accountIdMsbOffset,
            accountIdLsbOffset,
            eventLoopBufferSize,
            eventLoopBatchSize,
            List.of(sourceRingBuffer),
            List.of(),
            ringBufferProcessor
        );
    }

    public static RingBufferDefinition first(
        int batchSize,
        long bufferSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos,
        int metricsCollectionIterations,
        long metricsCollectionIntervalNanos,
        long accountIdMsbOffset,
        long accountIdLsbOffset,
        long eventLoopBufferSize,
        long eventLoopBatchSize,
        RingBufferProcessor ringBufferProcessor,
        int index
    ) {
        return new RingBufferDefinition(
            index,
            RecommendedEventLoopDistributeStrategy.STRIPE,
            batchSize,
            bufferSize,
            recordSize,
            maxIdleSpins,
            parkNanos,
            metricsCollectionIterations,
            metricsCollectionIntervalNanos,
            accountIdMsbOffset,
            accountIdLsbOffset,
            eventLoopBufferSize,
            eventLoopBatchSize,
            List.of(),
            List.of(),
            ringBufferProcessor
        );
    }

    public RingBufferDefinition newBufferSize(long newBufferSize) {
        return new RingBufferDefinition(
            this.index,
            this.distributeStrategy,
            this.batchSize,
            newBufferSize,
            this.recordSize,
            this.maxIdleSpins,
            this.parkNanos,
            this.metricsCollectionIterations,
            this.metricsCollectionIntervalNanos,
            this.accountIdMsbOffset,
            this.accountIdLsbOffset,
            this.eventLoopBufferSize,
            this.eventLoopBatchSize,
            this.previousDefinitions,
            this.nextDefinitions,
            this.ringBufferProcessor
        );
    }
}
