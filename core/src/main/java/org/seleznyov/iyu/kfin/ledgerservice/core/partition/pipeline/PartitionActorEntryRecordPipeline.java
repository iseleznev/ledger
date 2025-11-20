package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.AccountPartitionHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.AccountPartitionLazyResizeHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker.SWSRRingBufferWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.PipelineSWSRStripeEventLoopProcessor;

import javax.sql.DataSource;
import java.lang.foreign.Arena;
import java.util.Arrays;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;

public class PartitionActorEntryRecordPipeline implements Pipeline {

    private final Arena partitionArena;
    private final Arena[] stripeArenas;
    private final boolean[] stripeActivePipelines;

    private LedgerConfiguration ledgerConfiguration;

    private AccountPartitionHashTable partitionHashTable;
    private SWSRRingBufferHandler walRingBufferHandler;
    private PipelineSWSRStripeEventLoopProcessor stripeEventLoopProcessor;
    private SWSRRingBufferWorker stripeEventLoopWorker;
    private final PluggableMWSRPipeline commitConfirmPipeline;
    private final PluggableMWSRPipeline interPartitionsPipeline;
    private final PluggablePipelineSWSRPipeline[] stripeWalPipelines;
    private final DataSource dataSource;
    private final int partitionNumber;

    public PartitionActorEntryRecordPipeline(
        LedgerConfiguration ledgerConfiguration,
        PluggableMWSRPipeline commitConfirmPipeline,
        PluggableMWSRPipeline interPartitionsPipeline,
//        PluggablePipelineSWSRPipeline[] stripeWalPipelines,
        int partitionNumber,
        DataSource dataSource
    ) {
        this.partitionArena = Arena.ofShared();
        final int stripePipelinesCount = ledgerConfiguration.accountsPartition().partitionsCount();
        this.stripeArenas = new Arena[stripePipelinesCount];
        this.stripeActivePipelines = new boolean[stripePipelinesCount];
        this.commitConfirmPipeline = commitConfirmPipeline;
        this.interPartitionsPipeline = interPartitionsPipeline;
        this.stripeWalPipelines = new PluggablePipelineSWSRPipeline[stripePipelinesCount];
        this.ledgerConfiguration = ledgerConfiguration;
        this.dataSource = dataSource;
        this.partitionNumber = partitionNumber;
    }

    @Override
    public void initialize() {
        for (int index = 0; index < stripeActivePipelines.length; index++) {
            final PluggablePipelineSWSRPipeline stripePipelineHolder = new PartitionActorEntryRecordStripePipeline(
                ledgerConfiguration,
                commitConfirmPipeline,
                interPartitionsPipeline,
                partitionNumber,
                index,
                dataSource
            );
            this.stripeWalPipelines[index] = stripePipelineHolder;
            stripePipelineHolder.initialize();
        }
        this.partitionHashTable = new AccountPartitionLazyResizeHashTable(
            this.partitionArena,
            ledgerConfiguration.accountsPartition().partitionInitialAccountsCount(),
            ledgerConfiguration.accountsPartition().maxPsl()
        );
        this.walRingBufferHandler = new SWSRRingBufferHandler(
            this.partitionArena.allocate(ledgerConfiguration.wal().bufferSizeMb() * 1024 * 1024, CPU_CACHE_LINE_SIZE),
            true,
            true
        );
        this.stripeEventLoopProcessor = new PipelineSWSRStripeEventLoopProcessor(
            (PipelineSWSRRingBufferHandler[]) (Arrays.stream(this.stripeWalPipelines).map(PluggablePipelineSWSRPipeline::consumeRingBufferHandler).toArray()),
            ledgerConfiguration.ringBuffer().wal().writeAttempts()
        );
        this.stripeEventLoopWorker = new SWSRRingBufferWorker(
            this.walRingBufferHandler,
            this.stripeEventLoopProcessor,
            (int) ledgerConfiguration.wal().batchEntriesCount() * POSTGRES_ENTRY_RECORD_SIZE,
            POSTGRES_ENTRY_RECORD_SIZE,
            ledgerConfiguration.wal().maxIdleSpins(),
            ledgerConfiguration.wal().parkNanos()
        );
    }

    @Override
    public void start() {
        final Thread eventLoopWorkerthread = new Thread(
            this.stripeEventLoopWorker
        );
        eventLoopWorkerthread.start();
        for (PluggablePipelineSWSRPipeline stripeWalPipeline : this.stripeWalPipelines) {
            stripeWalPipeline.start();
        }
    }

    @Override
    public void stop() {
        this.stripeEventLoopWorker.stop();
    }
}
