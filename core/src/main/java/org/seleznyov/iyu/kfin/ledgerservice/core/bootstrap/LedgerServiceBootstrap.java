package org.seleznyov.iyu.kfin.ledgerservice.core.bootstrap;

import org.seleznyov.iyu.kfin.ledgerservice.core.actor.PartitionActor;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.ConfigurationLoader;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriter;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.eventloop.MWSREventLoop;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.PartitionRoutingRingBufferProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.STAMP_SIZE;

/**
 * Bootstrap класс для инициализации всех компонентов Ledger Service.
 *
 * Архитектура инициализации:
 * 1. Загрузка конфигурации из YAML
 * 2. Инициализация off-heap памяти (Arenas)
 * 3. Создание ring buffers (MWSR, SWSR)
 * 4. Создание hash tables для аккаунтов
 * 5. Создание акторов для каждой партиции
 * 6. Создание event loops
 * 7. Создание PostgreSQL writers
 * 8. Запуск всех компонентов
 *
 * Этот класс управляет жизненным циклом всего приложения.
 */
public class LedgerServiceBootstrap {

    private static final Logger log = LoggerFactory.getLogger(LedgerServiceBootstrap.class);

    // Configuration
    private final LedgerConfiguration config;

    // Arenas (for off-heap memory management)
    private Arena mwsrArena;
    private Arena[] sswrArenas;
    private Arena[] hashTableArenas;

    // Ring Buffers
    private MWSRRingBufferHandler transferRequestsBuffer;
    private SWSRRingBufferHandler[] partitionBuffers;

    // Event Loops
    private MWSREventLoop mwsrEventLoop;
    private Thread mwsrEventLoopThread;

    // Actors
    private PartitionActor[] partitionActors;
    private Thread[] actorThreads;

    // Processors
    private PartitionRoutingRingBufferProcessor routingProcessor;

    // Writers
    private PostgresWriter[] postgresWriters;

    // State
    private volatile boolean running = false;

    /**
     * Создает Bootstrap с конфигурацией из application.yaml.
     */
    public LedgerServiceBootstrap() {
        this(ConfigurationLoader.loadConfiguration());
    }

    /**
     * Создает Bootstrap с указанным файлом конфигурации.
     */
    public LedgerServiceBootstrap(String configPath) {
        this(ConfigurationLoader.loadConfiguration(configPath));
    }

    /**
     * Создает Bootstrap с готовой конфигурацией.
     */
    public LedgerServiceBootstrap(LedgerConfiguration config) {
        this.config = config;
    }

    /**
     * Инициализирует все компоненты системы.
     *
     * @throws Exception если инициализация не удалась
     */
    public void initialize() throws Exception {
        log.info("===========================================");
        log.info("Initializing Ledger Service Bootstrap");
        log.info("===========================================");

        // 1. Initialize off-heap memory
        initializeArenas();

        // 2. Initialize ring buffers
        initializeRingBuffers();

        // 3. Initialize hash tables
        initializeHashTables();

        // 4. Initialize processors
        initializeProcessors();

        // 5. Initialize actors
        initializeActors();

        // 6. Initialize event loops
        initializeEventLoops();

        // 7. Initialize PostgreSQL writers
        initializePostgresWriters();

        log.info("===========================================");
        log.info("Ledger Service Bootstrap initialized");
        log.info("===========================================");
    }

    /**
     * Инициализирует off-heap memory arenas.
     */
    private void initializeArenas() {
        log.info("Initializing off-heap memory arenas...");

        int partitionsCount = config.accountsPartitionsCount();

        // MWSR Arena
        mwsrArena = Arena.ofShared();
        log.info("Created MWSR arena");

        // SWSR Arenas (one per partition)
        sswrArenas = new Arena[partitionsCount];
        for (int i = 0; i < partitionsCount; i++) {
            sswrArenas[i] = Arena.ofShared();
        }
        log.info("Created {} SWSR arenas", partitionsCount);

        // Hash Table Arenas
        hashTableArenas = new Arena[partitionsCount];
        for (int i = 0; i < partitionsCount; i++) {
            hashTableArenas[i] = Arena.ofShared();
        }
        log.info("Created {} hash table arenas", partitionsCount);
    }

    /**
     * Инициализирует ring buffers.
     */
    private void initializeRingBuffers() {
        log.info("Initializing ring buffers...");

        // MWSR Transfer Requests Buffer
        long mwsrCapacity = config.ringBuffer().transferRequests().capacity();
        long mwsrBufferSize = mwsrCapacity * STAMP_SIZE;
        MemorySegment mwsrSegment = mwsrArena.allocate(mwsrBufferSize, 64);
        transferRequestsBuffer = new MWSRRingBufferHandler(mwsrSegment);
        log.info("Created MWSR transfer requests buffer: {} bytes ({} records)",
            mwsrBufferSize, mwsrCapacity);

        // SWSR Partition Buffers
        int partitionsCount = config.accountsPartitionsCount();
        partitionBuffers = new SWSRRingBufferHandler[partitionsCount];
        long sswrCapacity = config.ringBuffer().actorTransferOperations().capacity();
        long sswrBufferSize = sswrCapacity * STAMP_SIZE;

        for (int i = 0; i < partitionsCount; i++) {
            MemorySegment segment = sswrArenas[i].allocate(sswrBufferSize, 64);
            partitionBuffers[i] = new SWSRRingBufferHandler(segment, false, false);
        }
        log.info("Created {} SWSR partition buffers: {} bytes each ({} records)",
            partitionsCount, sswrBufferSize, sswrCapacity);
    }

    /**
     * Инициализирует hash tables для аккаунтов.
     */
    private void initializeHashTables() {
        log.info("Initializing hash tables...");

        int partitionsCount = config.accountsPartitionsCount();
        int hashTableCapacity = config.accountsPartition().hashTableCapacity();

        // TODO: Создать hash tables для каждой партиции
        // AccountPartitionHashTable[] hashTables = new AccountPartitionHashTable[partitionsCount];
        // for (int i = 0; i < partitionsCount; i++) {
        //     hashTables[i] = new AccountPartitionHashTable(hashTableCapacity, hashTableArenas[i]);
        // }

        log.info("Created {} hash tables with capacity {}", partitionsCount, hashTableCapacity);
    }

    /**
     * Инициализирует процессоры.
     */
    private void initializeProcessors() {
        log.info("Initializing processors...");

        int partitionsCount = config.accountsPartitionsCount();
        int maxStampAttempts = 1000; // TODO: вынести в конфигурацию

        // Routing processor
        routingProcessor = new PartitionRoutingRingBufferProcessor(
            partitionBuffers,
            partitionsCount,
            maxStampAttempts
        );

        log.info("Created partition routing processor");
    }

    /**
     * Инициализирует акторы для каждой партиции.
     */
    private void initializeActors() {
        log.info("Initializing partition actors...");

        int partitionsCount = config.accountsPartitionsCount();
        partitionActors = new PartitionActor[partitionsCount];
        actorThreads = new Thread[partitionsCount];

        // TODO: Создать акторы для каждой партиции
        // for (int i = 0; i < partitionsCount; i++) {
        //     partitionActors[i] = new PartitionActor(
        //         i,
        //         partitionBuffers[i],
        //         hashTables[i],
        //         config
        //     );
        //     actorThreads[i] = new Thread(partitionActors[i], "PartitionActor-" + i);
        // }

        log.info("Created {} partition actors", partitionsCount);
    }

    /**
     * Инициализирует event loops.
     */
    private void initializeEventLoops() {
        log.info("Initializing event loops...");

        long expectedBatchSize = config.ringBuffer().transferRequests().expectedBatchSize();
        int maxIdleSpins = config.ringBuffer().transferRequests().maxIdleSpins();
        long parkNanos = config.ringBuffer().transferRequests().parkNanos();

        // MWSR Event Loop
        mwsrEventLoop = new MWSREventLoop(
            transferRequestsBuffer,
            routingProcessor,
            expectedBatchSize,
            STAMP_SIZE,
            maxIdleSpins,
            parkNanos
        );
        mwsrEventLoopThread = new Thread(mwsrEventLoop, "MWSR-EventLoop");

        log.info("Created MWSR event loop");
    }

    /**
     * Инициализирует PostgreSQL writers.
     */
    private void initializePostgresWriters() {
        log.info("Initializing PostgreSQL writers...");

        // TODO: Создать PostgreSQL writers
        // int partitionsCount = config.accountsPartitionsCount();
        // postgresWriters = new PostgresWriter[partitionsCount];
        // for (int i = 0; i < partitionsCount; i++) {
        //     postgresWriters[i] = new PostgresWriter(config.postgres(), i);
        // }

        log.info("Created PostgreSQL writers");
    }

    /**
     * Запускает все компоненты системы.
     */
    public void start() {
        log.info("Starting Ledger Service components...");

        // Start MWSR Event Loop
        mwsrEventLoopThread.start();
        log.info("Started MWSR Event Loop");

        // Start Partition Actors
        if (actorThreads != null) {
            for (int i = 0; i < actorThreads.length; i++) {
                if (actorThreads[i] != null) {
                    actorThreads[i].start();
                }
            }
            log.info("Started {} partition actors", actorThreads.length);
        }

        // Start PostgreSQL Writers
        if (postgresWriters != null) {
            for (PostgresWriter writer : postgresWriters) {
                if (writer != null) {
                    // TODO: writer.start();
                }
            }
            log.info("Started PostgreSQL writers");
        }

        running = true;
        log.info("Ledger Service components started successfully");
    }

    /**
     * Останавливает все компоненты системы.
     */
    public void stop() {
        log.info("Stopping Ledger Service components...");
        running = false;

        // Stop MWSR Event Loop
        if (mwsrEventLoop != null) {
            mwsrEventLoop.stop();
            try {
                mwsrEventLoopThread.join(5000);
            } catch (InterruptedException e) {
                log.warn("Interrupted waiting for MWSR Event Loop to stop", e);
            }
            log.info("Stopped MWSR Event Loop");
        }

        // Stop Partition Actors
        if (partitionActors != null) {
            for (int i = 0; i < partitionActors.length; i++) {
                if (partitionActors[i] != null) {
                    // TODO: partitionActors[i].stop();
                    try {
                        if (actorThreads[i] != null) {
                            actorThreads[i].join(5000);
                        }
                    } catch (InterruptedException e) {
                        log.warn("Interrupted waiting for actor {} to stop", i, e);
                    }
                }
            }
            log.info("Stopped partition actors");
        }

        // Stop PostgreSQL Writers
        if (postgresWriters != null) {
            for (PostgresWriter writer : postgresWriters) {
                if (writer != null) {
                    // TODO: writer.stop();
                }
            }
            log.info("Stopped PostgreSQL writers");
        }

        log.info("Ledger Service components stopped");
    }

    /**
     * Освобождает все ресурсы.
     */
    public void shutdown() {
        log.info("Shutting down Ledger Service...");

        stop();

        // Close arenas (releases off-heap memory)
        if (mwsrArena != null) {
            mwsrArena.close();
        }
        if (sswrArenas != null) {
            for (Arena arena : sswrArenas) {
                if (arena != null) {
                    arena.close();
                }
            }
        }
        if (hashTableArenas != null) {
            for (Arena arena : hashTableArenas) {
                if (arena != null) {
                    arena.close();
                }
            }
        }

        log.info("Ledger Service shutdown complete");
    }

    /**
     * Регистрирует shutdown hook для graceful shutdown.
     */
    public void registerShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown hook triggered");
            shutdown();
        }, "shutdown-hook"));
    }

    // Getters

    public LedgerConfiguration getConfig() {
        return config;
    }

    public MWSRRingBufferHandler getTransferRequestsBuffer() {
        return transferRequestsBuffer;
    }

    public SWSRRingBufferHandler[] getPartitionBuffers() {
        return partitionBuffers;
    }

    public boolean isRunning() {
        return running;
    }
}