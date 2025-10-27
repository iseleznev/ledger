package org.seleznyov.iyu.kfin.ledgerservice.core.actor;

import com.zaxxer.hikari.HikariDataSource;
import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.*;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.AccountPartitionHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.AccountPartitionLazyResizeHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriteWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriter;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.eventloop.PipelineSWSRRingBufferWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.eventloop.SWSRRingBufferWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.eventloop.SimpleSWSRRingBufferWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SimpleSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.*;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.CommitConfirmRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.InterPartitionAmountsRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.MemoryCopyRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.SnapshotRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.snapshot.SnapshotWriter;
import org.seleznyov.iyu.kfin.ledgerservice.core.wal.WalWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommitConfirmOffsetConstants.COMMIT_CONFIRM_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.PartitionAmountOffsetConstants.PARTITION_AMOUNT_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.SnapshotOffsetConstants.POSTGRES_SNAPSHOT_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.STAMP_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.TRANSFER_OPERATION_SIZE;

/**
 * Builder для создания полной инфраструктуры одной партиции.
 * <p>
 * Партиция состоит из:
 * 1. SWSR Transfer Buffer - входящий буфер для transfer запросов от routing processor
 * 2. Partition Actor - обрабатывает transfers, commits, amounts
 * 3. SWSR WAL Buffer - буфер для записи в WAL
 * 4. WAL Event Loop - читает из WAL buffer и пишет в WAL chunk buffer (Pipeline SWSR)
 * 5. WAL Chunk Buffer - Pipeline SWSR для группировки перед записью в WAL
 * 6. WAL Writer - пишет chunks в файл WAL
 * 7. PostgreSQL Processor - читает из WAL chunk и пишет в БД
 * 8. SWSR Commit Buffer - буфер для коммитов от других партиций
 * 9. SWSR Partition Amount Buffer - буфер для amounts этой партиции
 * 10. Partition Amount Event Loop - распределяет amounts по партициям
 * 11. Account Hash Table - in-memory хеш-таблица аккаунтов
 * <p>
 * Поток данных:
 * Transfer Request → Actor → WAL Buffer → WAL Event Loop → WAL Chunk Buffer → WAL File
 * ↓
 * PostgreSQL Processor
 * ↓
 * Commit Buffer → Actor
 * Amount Buffer → Actor
 */
public class PartitionHolder {

    private static final Logger log = LoggerFactory.getLogger(PartitionHolder.class);

    // Arenas for off-heap memory
    private Arena transferOperationActorRingBufferArena;
    private Arena commitConfirmRingBufferArena;
    private Arena externalPartitionAmountRingBufferArena;
    private Arena entryRecordRingBufferArena;
    private Arena snapshotRingBufferArena;
    private Arena pipelineEntryRecordPartitionChunkRingBufferArena;
    private Arena pipelineSnapshotPartitionChunkRingBufferArena;
    private Arena accountsPartitionHashTableArena;
    private Arena postgresWorkerPartitionArena;

    // Ring Buffers
    private SimpleSWSRRingBufferHandler transferOperationActorRingBufferHandler;
    private MWSRRingBufferHandler commitConfirmRingBufferHandler;
    private SimpleSWSRRingBufferHandler externalPartitionAmountRingBufferHandler;
    private SWSRRingBufferHandler entryRecordRingBufferHandler;
    private SWSRRingBufferHandler snapshotRingBufferHandler;
    private SnapshotRingBufferStamper snapshotRingBufferStamper;
    private PipelineSWSRRingBufferHandler pipelineEntryRecordPartitionChunkRingBufferHandler;
    private PipelineSWSRRingBufferHandler pipelineSnapshotPartitionChunkRingBufferHandler;
    private AccountPartitionHashTable accountsPartitionHashTable;
    private RingBufferProcessor transferOperationActorRingBufferProcessor;
    private RingBufferProcessor commitConfirmRingBufferProcessor;
    private RingBufferProcessor externalPartitionAmountRingBufferProcessor;

    private PartitionActorWorker actorWorker;

    // Components

    // Threads
    private Thread actorThread;
    private Thread walEventLoopThread;
    private Thread amountEventLoopThread;

    // State
    private boolean initialized = false;
    private boolean started = false;
    private final LedgerConfiguration ledgerConfiguration;
    private final int partitionNumber;
    private final MWSRRingBufferHandler transferRequestRingBufferHandler;
    private final MWSRRingBufferHandler interPartitionsAmountsRingBufferHandler;
    private final InterPartitionAmountsRingBufferStamper interPartitionAmountsRingBufferStamper;
    private final SimpleSWSREventLoopByPartitionProcessor eventLoopByPartitionProcessor;

    /**
     * Создает builder для партиции.
     *
     * @param partitionNumber     номер партиции (0-based)
     * @param ledgerConfiguration конфигурация ledger
     */
    public PartitionHolder(
        LedgerConfiguration ledgerConfiguration,
        int partitionNumber,
        SimpleSWSREventLoopByPartitionProcessor eventLoopByPartitionProcessor,
        MWSRRingBufferHandler transferRequestRingBufferHandler,
        MWSRRingBufferHandler interPartitionsAmountsRingBufferHandler,
        InterPartitionAmountsRingBufferStamper interPartitionAmountsRingBufferStamper
    ) {
        this.partitionNumber = partitionNumber;
        this.ledgerConfiguration = ledgerConfiguration;
        this.transferRequestRingBufferHandler = transferRequestRingBufferHandler;
        this.interPartitionsAmountsRingBufferHandler = interPartitionsAmountsRingBufferHandler;
        this.interPartitionAmountsRingBufferStamper = interPartitionAmountsRingBufferStamper;
        this.eventLoopByPartitionProcessor = eventLoopByPartitionProcessor;
        log.debug("Created PartitionBuilder for partition {}", partitionNumber);
    }

    /**
     * Создает off-heap arenas для всех буферов партиции.
     */
    private void initializeArenas() {
        log.debug("Partition {}: Creating arenas...", partitionNumber);

        transferOperationActorRingBufferArena = Arena.ofShared();
        entryRecordRingBufferArena = Arena.ofShared();
        commitConfirmRingBufferArena = Arena.ofShared();
        externalPartitionAmountRingBufferArena = Arena.ofShared();
        snapshotRingBufferArena = Arena.ofShared();
        postgresWorkerPartitionArena = Arena.ofShared();

        log.debug("Partition {}: Created 7 arenas", partitionNumber);
    }

    private void unsafeInitializeRingBuffers() {
        this.transferOperationActorRingBufferHandler = simpleSWSRRingBufferHandler(
            ledgerConfiguration.ringBuffer().actorTransferOperations().recordsCount(),
            TRANSFER_OPERATION_SIZE,
            transferOperationActorRingBufferArena
        );

        final MemorySegment commitConfirmMemorySegment = commitConfirmRingBufferArena.allocate(ledgerConfiguration.ringBuffer().commitsConfirmations().recordsCount() * COMMIT_CONFIRM_SIZE, CPU_CACHE_LINE_SIZE);
        this.commitConfirmRingBufferHandler = new MWSRRingBufferHandler(commitConfirmMemorySegment);

        this.externalPartitionAmountRingBufferHandler = simpleSWSRRingBufferHandler(
            ledgerConfiguration.ringBuffer().externalPartitionsAmounts().recordsCount(),
            PARTITION_AMOUNT_SIZE,
            externalPartitionAmountRingBufferArena
        );

        this.entryRecordRingBufferHandler = swsrRingBufferHandler(
            ledgerConfiguration.ringBuffer().entryRecords().recordsCount(),
            POSTGRES_ENTRY_RECORD_SIZE,
            entryRecordRingBufferArena
        );

        this.snapshotRingBufferHandler = swsrRingBufferHandler(
            ledgerConfiguration.ringBuffer().snapshots().recordsCount(),
            POSTGRES_SNAPSHOT_SIZE,
            snapshotRingBufferArena
        );
    }

    private PartitionActorWorker unsafeInitializeActorWorker() {
        final PartitionActor partitionActor = new PartitionActor(
            ledgerConfiguration,
            transferOperationActorRingBufferHandler,
            commitConfirmRingBufferHandler,
            externalPartitionAmountRingBufferHandler,
            new PartitionActorTransferRingBufferProcessor(
                accountsPartitionHashTable,
                entryRecordRingBufferHandler,
                snapshotRingBufferHandler,
                partitionNumber,
                ledgerConfiguration
            ),
            new PartitionActorCommitConfirmRingBufferProcessor(
                ledgerConfiguration,
                accountsPartitionHashTable
            ),
            new PartitionActorPartitionAmountRingBufferProcessor(
                externalPartitionAmountRingBufferHandler,
                new SnapshotRingBufferStamper(accountsPartitionHashTable),
                snapshotRingBufferHandler,
                ledgerConfiguration,
                accountsPartitionHashTable,
                partitionNumber
            )
        );
        this.actorWorker = new PartitionActorWorker(ledgerConfiguration, partitionActor);

        return this.actorWorker;
    }

    private void unsafeInitializeWorkers(HikariDataSource dataSource) {
        final PartitionActorWorker actorWorker = unsafeInitializeActorWorker();
        final PipelineSWSRRingBufferHandler[] handlers = new PipelineSWSRRingBufferHandler[ledgerConfiguration.ringBuffer().wal().writeAttempts()];
        for (int i = 0; i < handlers.length; i++) {
            handlers[i] = new PipelineSWSRRingBufferHandler();
            final SWSRRingBufferWorker entryRecordEventLoopWorker = new SWSRRingBufferWorker(
                entryRecordRingBufferHandler,
                new SWPipelineSRStripeEventLoopProcessor(
                    handlers,
                    new MemoryCopyRingBufferStamper(handlers[i].memorySegment()),
                    ledgerConfiguration.ringBuffer().wal().writeAttempts()
                ),

            /*
                    SWSRRingBufferHandler ringBuffer,
        RingBufferProcessor processor,
        int expectedBatchSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos

             */
            );
            final SnapshotWriterRingBufferProcessor snapshotWriterProcessor = new SnapshotWriterRingBufferProcessor(
                ledgerConfiguration,
                new SnapshotWriter(
                    ledgerConfiguration,
                    partitionNumber,
                    0
                )
            );

            final WalWriterRingBufferProcessor walWriterProcessor = new WalWriterRingBufferProcessor(
                ledgerConfiguration,
                commitConfirmRingBufferHandler,
                new CommitConfirmRingBufferStamper(),
                this.interPartitionsAmountsRingBufferHandler,
                this.interPartitionAmountsRingBufferStamper,
                new WalWriter(
                    ledgerConfiguration,
                    partitionNumber,
                    0
                    /*
                            LedgerConfiguration ledgerConfiguration,
        int partitionNumber,
        long walFileOffset

                     */
                )
            );
            eventLoopByPartitionProcessor.ringBufferHandler(partitionNumber, externalPartitionAmountRingBufferHandler);
            final PostgresWriteWorker[] writeWorkers = new PostgresWriteWorker[ledgerConfiguration.postgres().workerThreadsCount()];
            final PostgresWriter postgresWriter = new PostgresWriter(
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

            for (int j = 0; j < writeWorkers.length; j++) {
                writeWorkers[j] = new PostgresWriteWorker(
                    pipelineEntryRecordPartitionChunkRingBufferHandler.memorySegment(),
                    postgresWriter,
                    (long) ledgerConfiguration.postgres().batchRecordsCount() * POSTGRES_ENTRY_RECORD_SIZE,
                    ledgerConfiguration.postgres().maxIdleSpins(),
                    ledgerConfiguration.postgres().parkNanos()
                );
            }
            final PostgresRingBufferProcessor entryRecordPostgresRingBufferProcessor = new PostgresRingBufferProcessor(
                ledgerConfiguration,
                postgresWriter,
                walWriterProcessor,
                writeWorkers,
                POSTGRES_ENTRY_RECORD_SIZE
            );

            final PipelineSWSRRingBufferWorker entryRecordProcessingWorker = new PipelineSWSRRingBufferWorker(
                handlers[i],
                entryRecordPostgresRingBufferProcessor,
                0,
                0,
                0,
                0
            );

            final PostgresWriter snapshotPostgresWriter = new PostgresWriter(
                ledgerConfiguration,
                dataSource,
                """
                    COPY ledger.entries_snapshots
                    (balance, id, created_at, operation_date,
                     account_id, currency_code, snapshot_ordinal, last_entry_record_ordinal)
                    FROM STDIN WITH (FORMAT BINARY)
                    """,
                true
            );

            final PostgresWriteWorker[] snapshotWriteWorkers = new PostgresWriteWorker[ledgerConfiguration.snapshot().workerThreadsCount()];
            for (int j = 0; j < snapshotWriteWorkers.length; j++) {
                snapshotWriteWorkers[j] = new PostgresWriteWorker(
                    pipelineSnapshotPartitionChunkRingBufferHandler.memorySegment(),
                    snapshotPostgresWriter,
                    (long) ledgerConfiguration.snapshot().batchRecordsCount() * POSTGRES_SNAPSHOT_SIZE,
                    ledgerConfiguration.postgres().maxIdleSpins(),
                    ledgerConfiguration.postgres().parkNanos()
                );
            }
            final PostgresRingBufferProcessor snapshotPostgresRingBufferProcessor = new PostgresRingBufferProcessor(
                ledgerConfiguration,
                snapshotPostgresWriter,
                snapshotWriterProcessor,
                snapshotWriteWorkers,
                POSTGRES_SNAPSHOT_SIZE
            );
            final PipelineSWSRRingBufferWorker snapshotProcessingWorker = new PipelineSWSRRingBufferWorker(
                handlers[i],
                snapshotPostgresRingBufferProcessor,
                0,
                0,
                0,
                0
            );
        }

        final PartitionActor partitionActor = new PartitionActor(
            ledgerConfiguration,
            transferOperationActorRingBufferHandler,
            commitConfirmRingBufferHandler,
            externalPartitionAmountRingBufferHandler,
            new PartitionActorTransferRingBufferProcessor(
                accountsPartitionHashTable,
                entryRecordRingBufferHandler,
                snapshotRingBufferHandler,
                partitionNumber,
                ledgerConfiguration
            ),
            new PartitionActorCommitConfirmRingBufferProcessor(
                ledgerConfiguration,
                accountsPartitionHashTable
            ),
            new PartitionActorPartitionAmountRingBufferProcessor(
                externalPartitionAmountRingBufferHandler,
                new SnapshotRingBufferStamper(accountsPartitionHashTable),
                snapshotRingBufferHandler,
                ledgerConfiguration,
                accountsPartitionHashTable,
                partitionNumber
            )
        );
        this.actorWorker = new PartitionActorWorker(ledgerConfiguration, partitionActor);
    }

    private void simpleSWSRRingBufferWorker(
        SimpleSWSRRingBufferHandler handler,
        RingBufferProcessor processor,
        int maxBatchSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos
    ) {
        final SimpleSWSRRingBufferWorker worker = new SimpleSWSRRingBufferWorker(
            handler, processor, maxBatchSize, recordSize, maxIdleSpins, parkNanos
        );
    }

    private SimpleSWSRRingBufferHandler simpleSWSRRingBufferHandler(
        long recordsCount,
        long recordSize,
        Arena arena
    ) {
        long ringBufferSize = recordsCount * recordSize;
        MemorySegment memorySegment = arena.allocate(ringBufferSize, 64);
        return new SimpleSWSRRingBufferHandler(memorySegment);
    }

    private SWSRRingBufferHandler swsrRingBufferHandler(
        long recordsCount,
        long recordSize,
        Arena arena
    ) {
        long ringBufferSize = recordsCount * recordSize;
        MemorySegment memorySegment = arena.allocate(ringBufferSize, 64);
        return new SWSRRingBufferHandler(memorySegment, true, true);
    }

    /**
     * Создает hash table для аккаунтов партиции.
     */
    private void initializeHashTable() {
        log.debug("Partition {}: Creating hash table...", partitionNumber);

        int hashTableCapacity = config.accountsPartition().hashTableCapacity();
        int maxAcceptedPsl = config.accountsPartition().maxAcceptedPsl();

        hashTable = new AccountPartitionLazyResizeHashTable(accountsPartitionHashTableArena, hashTableCapacity, maxAcceptedPsl);

        log.debug("Partition {}: Hash table created with capacity {}", partitionNumber, hashTableCapacity);
    }

    /**
     * Создает partition actor с процессорами.
     */
    private void initializeActor() {
        log.debug("Partition {}: Creating actor...", partitionNumber);

        // Create snapshot stamper
        SnapshotRingBufferStamper snapshotStamper = new SnapshotRingBufferStamper(hashTable);

        // Create processors
        PartitionActorTransferProcessor transferProcessor = new PartitionActorTransferProcessor(
            hashTable,
            transferBuffer,
            walBuffer,
            snapshotStamper,
            snapshotBuffer,
            partitionNumber
        );

        PartitionActorCommitProcessor commitProcessor = new PartitionActorCommitProcessor(
            commitBuffer
        );

        PartitionActorPartitionAmountProcessor amountProcessor = new PartitionActorPartitionAmountProcessor(
            partitionAmountBuffer,
            snapshotStamper,
            snapshotBuffer
        );

        // Create actor
        actor = new PartitionActor(
            hashTable,
            transferProcessor,
            commitProcessor,
            amountProcessor,
            config
        );

        log.debug("Partition {}: Actor created", partitionNumber);
    }

    /**
     * Создает WAL event loop и WAL writer.
     */
    private void initializeWalComponents() {
        log.debug("Partition {}: Creating WAL components...", partitionNumber);

        // WAL Writer Processor (читает из WAL chunk buffer и пишет в файл)
        RingBufferProcessor walWriterProcessor = new WalWriterRingBufferProcessor(
            config.wal().path() + "/partition-" + partitionNumber,
            config.wal().maxFileSize()
        );

        // WAL Event Loop (читает из walBuffer и пишет в walChunkBuffer)
        walEventLoop = new SWSRRingBufferWorker(
            walBuffer,
            walWriterProcessor,
            (int) config.ringBuffer().wal().expectedBatchSize(),
            (int) STAMP_SIZE,
            config.ringBuffer().wal().maxIdleSpins(),
            config.ringBuffer().wal().parkNanos()
        );

        log.debug("Partition {}: WAL components created", partitionNumber);
    }

    /**
     * Создает PostgreSQL writer для партиции.
     */
    private void initializePostgresWriter() {
        log.debug("Partition {}: Creating PostgreSQL writer...", partitionNumber);

        // TODO: Создать PostgresWriter
        // postgresWriter = new PostgresWriter(
        //     config.postgres(),
        //     partitionNumber,
        //     walChunkBuffer,
        //     commitBuffer
        // );

        log.debug("Partition {}: PostgreSQL writer created", partitionNumber);
    }

    /**
     * Создает event loop для распределения amounts.
     */
    private void initializeAmountEventLoop() {
        log.debug("Partition {}: Creating amount event loop...", partitionNumber);

        // TODO: Создать processor для amounts
        // RingBufferProcessor amountProcessor = new AmountDistributionProcessor(...);

        // amountEventLoop = new SWSRRingBufferWorker(
        //     partitionAmountBuffer,
        //     amountProcessor,
        //     (int) config.ringBuffer().partitionAmounts().expectedBatchSize(),
        //     (int) STAMP_SIZE,
        //     config.partitionActor().maxIdleSpins(),
        //     config.partitionActor().parkNanos()
        // );

        log.debug("Partition {}: Amount event loop created", partitionNumber);
    }

    /**
     * Запускает все потоки партиции.
     */
    public PartitionHolder start() {
        if (!initialized) {
            throw new IllegalStateException("Partition " + partitionNumber + " not initialized");
        }
        if (started) {
            throw new IllegalStateException("Partition " + partitionNumber + " already started");
        }

        log.info("Starting partition {}...", partitionNumber);

        // 1. Start WAL event loop
        walEventLoopThread = new Thread(walEventLoop, "Partition-" + partitionNumber + "-WAL-EventLoop");
        walEventLoopThread.start();
        log.debug("Partition {}: WAL event loop started", partitionNumber);

        // 2. Start PostgreSQL writer
        if (postgresWriter != null) {
            // TODO: postgresWriter.start();
            log.debug("Partition {}: PostgreSQL writer started", partitionNumber);
        }

        // 3. Start amount event loop
        if (amountEventLoop != null) {
            amountEventLoopThread = new Thread(amountEventLoop, "Partition-" + partitionNumber + "-Amount-EventLoop");
            amountEventLoopThread.start();
            log.debug("Partition {}: Amount event loop started", partitionNumber);
        }

        // 4. Start actor (runs in a loop, should be started last)
        if (actor != null) {
            actorThread = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    actor.processActor(partitionNumber);
                }
            }, "Partition-" + partitionNumber + "-Actor");
            actorThread.start();
            log.debug("Partition {}: Actor started", partitionNumber);
        }

        started = true;
        log.info("Partition {} started successfully", partitionNumber);

        return this;
    }

    /**
     * Останавливает все потоки партиции.
     */
    public void stop() {
        if (!started) {
            return;
        }

        log.info("Stopping partition {}...", partitionNumber);

        // Stop in reverse order

        // 1. Stop actor
        if (actorThread != null) {
            actorThread.interrupt();
            try {
                actorThread.join(5000);
            } catch (InterruptedException e) {
                log.warn("Partition {}: Interrupted waiting for actor to stop", partitionNumber, e);
            }
            log.debug("Partition {}: Actor stopped", partitionNumber);
        }

        // 2. Stop amount event loop
        if (amountEventLoop != null) {
            amountEventLoop.stop();
            try {
                amountEventLoopThread.join(5000);
            } catch (InterruptedException e) {
                log.warn("Partition {}: Interrupted waiting for amount event loop to stop", partitionNumber, e);
            }
            log.debug("Partition {}: Amount event loop stopped", partitionNumber);
        }

        // 3. Stop PostgreSQL writer
        if (postgresWriter != null) {
            // TODO: postgresWriter.stop();
            log.debug("Partition {}: PostgreSQL writer stopped", partitionNumber);
        }

        // 4. Stop WAL event loop
        if (walEventLoop != null) {
            walEventLoop.stop();
            try {
                walEventLoopThread.join(5000);
            } catch (InterruptedException e) {
                log.warn("Partition {}: Interrupted waiting for WAL event loop to stop", partitionNumber, e);
            }
            log.debug("Partition {}: WAL event loop stopped", partitionNumber);
        }

        started = false;
        log.info("Partition {} stopped", partitionNumber);
    }

    /**
     * Освобождает все ресурсы партиции.
     */
    public void shutdown() {
        log.info("Shutting down partition {}...", partitionNumber);

        stop();

        // Close arenas (releases off-heap memory)
        if (transferOperationActorRingBufferArena != null) {
            transferOperationActorRingBufferArena.close();
        }
        if (entryRecordRingBufferArena != null) {
            entryRecordRingBufferArena.close();
        }
        if (walChunkBufferArena != null) {
            walChunkBufferArena.close();
        }
        if (commitBufferArena != null) {
            commitBufferArena.close();
        }
        if (amountBufferArena != null) {
            amountBufferArena.close();
        }
        if (snapshotBufferArena != null) {
            snapshotBufferArena.close();
        }
        if (accountsPartitionHashTableArena != null) {
            accountsPartitionHashTableArena.close();
        }

        log.info("Partition {} shutdown complete", partitionNumber);
    }

    // Getters

    public int getPartitionNumber() {
        return partitionNumber;
    }

    public SWSRRingBufferHandler getTransferBuffer() {
        return transferBuffer;
    }

    public SWSRRingBufferHandler getCommitBuffer() {
        return commitBuffer;
    }

    public SWSRRingBufferHandler getPartitionAmountBuffer() {
        return partitionAmountBuffer;
    }

    public AccountPartitionHashTable getHashTable() {
        return hashTable;
    }

    public boolean isInitialized() {
        return initialized;
    }

    public boolean isStarted() {
        return started;
    }

    /**
     * Билдер создает партицию.
     */
    public Partition build() {
        if (!initialized) {
            initializePartition();
        }

        return new Partition(
            partitionNumber,
            transferBuffer,
            walBuffer,
            walChunkBuffer,
            commitBuffer,
            partitionAmountBuffer,
            hashTable,
            actor,
            walEventLoop,
            postgresWriter,
            amountEventLoop,
            actorThread,
            walEventLoopThread,
            amountEventLoopThread
        );
    }
}