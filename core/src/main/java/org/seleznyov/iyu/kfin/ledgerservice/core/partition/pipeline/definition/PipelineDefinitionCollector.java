package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.PipelineHolder;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.util.List;

public class PipelineDefinitionCollector {

    private RingBufferDefinition firstRingBufferDefinition;
    private RingBufferDefinition currentRingBufferDefinition;
    private RingBufferDefinition lastRingBufferDefinition;

    private boolean inTerminateState = false;
    private int definitionIndexCounter = 0;

    RingBufferDefinition getFirst() {
        return this.firstRingBufferDefinition;
    }

    public void mwsrFirstDefinition(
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
        RingBufferDefinition sourceDefinition
    ) {
        mwsrFirstDefinition(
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
            sourceDefinition,
            RecommendedEventLoopDistributeStrategy.HASH
        );
    }

    public void mwsrFirstDefinition(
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
        RingBufferDefinition sourceDefinition,
        RecommendedEventLoopDistributeStrategy distributeStrategy
    ) {
//        if (RingBufferType.MWSR.equals(firstRingBufferDefinition.ringBufferType)) {
//            firstRingBufferDefinition.previousDefinitions.add(sourceDefinition);
//            return;
//        }
        RingBufferDefinition updatedDefinition = new RingBufferDefinition(
            firstRingBufferDefinition.index(),
//            RingBufferType.MWSR,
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
            List.of(sourceDefinition),
            firstRingBufferDefinition.nextDefinitions(),
            firstRingBufferDefinition.ringBufferProcessor()
        );
        updatedDefinition.previousDefinitions().add(sourceDefinition);
        if (firstRingBufferDefinition == currentRingBufferDefinition) {
            currentRingBufferDefinition = updatedDefinition;
        }
        if (lastRingBufferDefinition == firstRingBufferDefinition) {
            lastRingBufferDefinition = updatedDefinition;
        }
        firstRingBufferDefinition = updatedDefinition;
    }

    RingBufferDefinition getLast() {
        return this.lastRingBufferDefinition;
    }

    public PipelineDefinitionCollector nextWithSequenceId(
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
        RingBufferProcessor ringBufferProcessor
    ) {
        return next(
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
            ringBufferProcessor,
            RecommendedEventLoopDistributeStrategy.STRIPE
        );
    }

    public PipelineDefinitionCollector nextWithSequenceId(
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
        RecommendedEventLoopDistributeStrategy distributeStrategy
    ) {
        return next(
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
            ringBufferProcessor,
            distributeStrategy
        );
    }

    public PipelineDefinitionCollector nextWithPipelineRingBuffer(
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
        RingBufferProcessor ringBufferProcessor
    ) {
        return next(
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
            ringBufferProcessor,
            RecommendedEventLoopDistributeStrategy.STRIPE
        );
    }

    public PipelineDefinitionCollector nextWithPipelineRingBuffer(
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
        RecommendedEventLoopDistributeStrategy distributeStrategy
    ) {
        return next(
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
            ringBufferProcessor,
            distributeStrategy
        );
    }

    public PipelineDefinitionCollector next(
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
        RingBufferProcessor ringBufferProcessor
    ) {
        return next(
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
            ringBufferProcessor,
            RecommendedEventLoopDistributeStrategy.STRIPE
        );
    }

    public PipelineDefinitionCollector next(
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
        RecommendedEventLoopDistributeStrategy distributeStrategy
    ) {
        if (inTerminateState) {
            throw new IllegalStateException("Can't join ring buffer after terminate");
        }
        if (firstRingBufferDefinition == null) {
            firstRingBufferDefinition = RingBufferDefinition.first(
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
                ringBufferProcessor,
                definitionIndexCounter++
            );
            currentRingBufferDefinition = firstRingBufferDefinition;
        } else {
            currentRingBufferDefinition.nextDefinitions().add(
                RingBufferDefinition.next(
                    this.currentRingBufferDefinition,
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
                    ringBufferProcessor,
                    definitionIndexCounter++
                )
            );
            if (currentRingBufferDefinition.nextDefinitions().size() > 1) {
                throw new IllegalStateException("Ring buffer definition can't have more than one next definition");
            }
            if (currentRingBufferDefinition.nextDefinitions().isEmpty()) {
                throw new IllegalStateException("Ring buffer definition can't have no next definition");
            }
            currentRingBufferDefinition = currentRingBufferDefinition.nextDefinitions().getFirst();
        }
        lastRingBufferDefinition = currentRingBufferDefinition;
        currentRingBufferDefinition = currentRingBufferDefinition.nextDefinitions().getFirst();
        return this;
    }

    public PipelineDefinitionCollector terminate() {
        inTerminateState = true;
        return this;
    }

    public PipelineDefinitionCollector join(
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
        RingBufferProcessor ringBufferProcessor
    ) {
        if (currentRingBufferDefinition.nextDefinitions().isEmpty()) {
            throw new IllegalStateException("Can't join ring buffer without next definition");
        }
        definitionIndexCounter++;
        currentRingBufferDefinition.nextDefinitions().add(
            new RingBufferDefinition(
                ++definitionIndexCounter,
                currentRingBufferDefinition.nextDefinitions().stream().findFirst().get().distributeStrategy(),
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
                List.of(currentRingBufferDefinition),
                List.of(),
                ringBufferProcessor
            )
        );
        terminate();
        return this;
    }

    public PipelineDefinitionCollector join(RingBufferDefinition definition) {
        if (currentRingBufferDefinition.nextDefinitions().isEmpty()) {
            throw new IllegalStateException("Can't join ring buffer without next definition");
        }
        if (definition.previousDefinitions().stream().noneMatch(prevDefinition -> prevDefinition.index() == currentRingBufferDefinition.index())) {
            definition.previousDefinitions().add(currentRingBufferDefinition);
        }
        currentRingBufferDefinition.nextDefinitions().add(definition);
        terminate();
        return this;
    }

    public PipelineDefinitionCollector join(PipelineDefinitionCollector pipelineDefinitionCollector) {
        if (currentRingBufferDefinition.nextDefinitions().isEmpty()) {
            throw new IllegalStateException("Can't join ring buffer without next definition");
        }
        final RingBufferDefinition firstDefinition = pipelineDefinitionCollector.getFirst();
        firstDefinition.previousDefinitions().add(currentRingBufferDefinition);
        currentRingBufferDefinition.nextDefinitions().add(firstDefinition);
        terminate();
        return this;
    }

    public PipelineDefinitionCollector joinAll(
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
        List<PipelineDefinitionCollector> pipelineDefinitionCollectors
    ) {
        next(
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
            pipelineDefinitionCollectors.getFirst().getFirst().ringBufferProcessor()
        );
        if (pipelineDefinitionCollectors.size() > 1) {
            for (int i = 1; i < pipelineDefinitionCollectors.size(); i++) {
                currentRingBufferDefinition.nextDefinitions().add(pipelineDefinitionCollectors.get(i).getFirst());
            }
            inTerminateState = true;
        }
        lastRingBufferDefinition = currentRingBufferDefinition;
        return this;
    }

    public PipelineDefinitionCollector next(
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
        PipelineDefinitionCollector pipelineDefinitionCollector
    ) {
        if (pipelineDefinitionCollector.getFirst().previousDefinitions().size() > 1) {
            pipelineDefinitionCollector.mwsrFirstDefinition(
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
                this.lastRingBufferDefinition
            );
            inTerminateState = true;
        }
        next(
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
            pipelineDefinitionCollector.getFirst().ringBufferProcessor()
        );
        return this;
    }

    public PipelineHolder collect(
        LedgerConfiguration configuration,
        int defaultRecordSize
    ) {
        if (firstRingBufferDefinition == null) {
            throw new IllegalStateException("Pipeline is empty - no ring buffers defined");
        }

        return new PipelineHolder(
            firstRingBufferDefinition,
            configuration,
            true,
            true,
            true,
            true,
            25
        );
        /*
                RingBufferDefinition firstDefinition,
        LedgerConfiguration configuration,
        int defaultRecordSize,
        boolean enableMetrics,
        boolean enableAdaptation,
        boolean enableBackpressure,
        boolean enableOverflow,
        long overflowQueueCapacity

         */
    }
}
