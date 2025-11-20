package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriteWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriter;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker.PipelineSWSRRingBufferWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.PostgresRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.WalWriterRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.MemoryCopyRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.wal.WalFileOffsetReader;
import org.seleznyov.iyu.kfin.ledgerservice.core.wal.WalWriter;

import javax.sql.DataSource;
import java.lang.foreign.Arena;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;

public class PartitionActorEntryRecordStripePipeline implements PluggablePipeline {

    private LedgerConfiguration ledgerConfiguration;

    private final Arena stripeArena;
    private PipelineSWSRRingBufferHandler pipelineSWSRRingBufferHandler;
    private WalWriterRingBufferProcessor walWriterRingBufferProcessor;
    private PostgresRingBufferProcessor postgresRingBufferProcessor;
    private WalWriter walWriter;
    private PipelineSWSRRingBufferWorker walPipelineWriterWorker;
    private PipelineSWSRRingBufferWorker postgresPipelineWriterWorker;
    private PostgresWriter postgresWriter;
    private final PostgresWriteWorker[] postgresWriteWorkers;
    private final int partitionNumber;
    private final int stripeWorkerNumber;
    private final PluggableMWSRPipeline commitConfirmPipeline;
    private final PluggableMWSRPipeline interPartitionsPipeline;
    private final DataSource dataSource;
    private final MemoryCopyRingBufferStamper memoryCopyRingBufferStamper;
    private final WalFileOffsetReader walFileOffsetReader = new WalFileOffsetReader();

    public PartitionActorEntryRecordStripePipeline(
        LedgerConfiguration ledgerConfiguration,
        PluggableMWSRPipeline commitConfirmPipeline,
        PluggableMWSRPipeline interPartitionsPipeline,
        int partitionNumber,
        int stripeWorkerNumber,
        DataSource dataSource
    ) {
        final int stripePipelinesCount = ledgerConfiguration.accountsPartition().partitionsCount();
        this.stripeArena = Arena.ofShared();
        this.commitConfirmPipeline = commitConfirmPipeline;
        this.interPartitionsPipeline = interPartitionsPipeline;
        this.ledgerConfiguration = ledgerConfiguration;
        this.dataSource = dataSource;
        this.partitionNumber = partitionNumber;
        this.stripeWorkerNumber = stripeWorkerNumber;
        this.postgresWriteWorkers = new PostgresWriteWorker[ledgerConfiguration.postgres().workerThreadsPerStripePipelineCount() * stripePipelinesCount];
        this.memoryCopyRingBufferStamper = new MemoryCopyRingBufferStamper();
    }

    public void ledgerConfiguration(LedgerConfiguration ledgerConfiguration) {
        this.stop();
        this.ledgerConfiguration = ledgerConfiguration;
        this.initialize();
        this.start();
    }

    @Override
    public void initialize() {
        final long[] walFileOffsetParameters = walFileOffsetReader.readOffset(partitionNumber, stripeWorkerNumber, ledgerConfiguration.wal().path());

        this.walWriter = new WalWriter(
            ledgerConfiguration,
            partitionNumber,
            walFileOffsetParameters[1]
        );
        walWriterRingBufferProcessor = new WalWriterRingBufferProcessor(
            ledgerConfiguration,
            commitConfirmPipeline.plugRingBufferHandler(),
            commitConfirmPipeline.plugRingBufferStamper(),
            interPartitionsPipeline.plugRingBufferHandler(),
            interPartitionsPipeline.plugRingBufferStamper(),
            this.walWriter
        );

        this.postgresWriter = new PostgresWriter(
            ledgerConfiguration,
            dataSource,
            """
                COPY ledger.entry_records
                (id, account_id, transaction_id, entry_type, amount,
                 created_at_millis, operation_date_epoch_day, idempotency_key,
                 currency_code, entry_ordinal)
                FROM STDIN WITH (FORMAT BINARY)
                """,
            true
        );
        for (int workerIndex = 0; workerIndex < ledgerConfiguration.postgres().workerThreadsPerStripePipelineCount(); workerIndex++) {
            this.postgresWriteWorkers[workerIndex] = new PostgresWriteWorker(
                stripeArena.allocate(
                    ledgerConfiguration.postgres().maxPoolSize()
                ),
                this.postgresWriter,
                ledgerConfiguration.postgres().maxPoolSize(),
                ledgerConfiguration.postgres().maxIdleSpins(),
                ledgerConfiguration.postgres().parkNanos()
            );
        }
        this.postgresRingBufferProcessor = new PostgresRingBufferProcessor(
            ledgerConfiguration,
            this.postgresWriter,
            this.walWriterRingBufferProcessor,
            this.postgresWriteWorkers,
            POSTGRES_ENTRY_RECORD_SIZE
        );

        this.pipelineSWSRRingBufferHandler = new PipelineSWSRRingBufferHandler(
            stripeArena.allocate((long) ledgerConfiguration.entries().batchEntriesCount() * POSTGRES_ENTRY_RECORD_SIZE),
            postgresRingBufferProcessor
        );
        this.postgresPipelineWriterWorker = new PipelineSWSRRingBufferWorker(
            this.pipelineSWSRRingBufferHandler,
            this.postgresRingBufferProcessor,
            ledgerConfiguration.postgres().batchRecordsCount() * POSTGRES_ENTRY_RECORD_SIZE,
            POSTGRES_ENTRY_RECORD_SIZE,
            ledgerConfiguration.wal().maxIdleSpins(),
            ledgerConfiguration.wal().parkNanos()
        );
        this.walPipelineWriterWorker = new PipelineSWSRRingBufferWorker(
            this.pipelineSWSRRingBufferHandler,
            this.walWriterRingBufferProcessor,
            (int) ledgerConfiguration.wal().batchEntriesCount() * POSTGRES_ENTRY_RECORD_SIZE,
            POSTGRES_ENTRY_RECORD_SIZE,
            ledgerConfiguration.wal().maxIdleSpins(),
            ledgerConfiguration.wal().parkNanos()
        );
    }

    @Override
    public void start() {
        final Thread walWorkerthread = new Thread(
            this.walPipelineWriterWorker
        );
        walWorkerthread.start();

        final Thread postgresWorkerthread = new Thread(
            this.postgresPipelineWriterWorker
        );
        postgresWorkerthread.start();

        for (PostgresWriteWorker postgresWriteWorker : this.postgresWriteWorkers) {
            final Thread postgresWriteWorkerThread = new Thread(
                postgresWriteWorker
            );
            postgresWriteWorkerThread.start();
        }
    }

    @Override
    public void stop() {
        this.walPipelineWriterWorker.stop();
        this.postgresPipelineWriterWorker.stop();
        for (PostgresWriteWorker postgresWriteWorker : this.postgresWriteWorkers) {
            postgresWriteWorker.stop();
        }
    }
}
