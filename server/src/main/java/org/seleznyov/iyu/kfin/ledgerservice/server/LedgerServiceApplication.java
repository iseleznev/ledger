package org.seleznyov.iyu.kfin.ledgerservice.server;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.eventloop.MWSREventLoop;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.PartitionRoutingRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.NettyTransferServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.TRANSFER_OPERATION_SIZE;

/**
 * Главный класс приложения Ledger Service.
 *
 * Архитектура:
 * 1. Netty сервер с несколькими worker потоками принимает transfer запросы
 * 2. Worker потоки записывают запросы в общий MWSR RingBuffer (off-heap)
 * 3. MWSREventLoop читает из MWSR buffer и маршрутизирует в SWSR buffers по партициям
 * 4. Каждая партиция имеет свой SWSR buffer и обрабатывается своим актором
 */
public class LedgerServiceApplication {

    private static final Logger log = LoggerFactory.getLogger(LedgerServiceApplication.class);

    // Конфигурация
    private static final int NETTY_PORT = 8080;
    private static final int NETTY_WORKER_THREADS = 4;
    private static final int TOTAL_PARTITIONS = 16;

    // Размеры буферов (в количестве записей)
    private static final int MWSR_BUFFER_CAPACITY = 10_000;
    private static final int SWSR_BUFFER_CAPACITY = 1_000;

    // EventLoop конфигурация
    private static final long EXPECTED_BATCH_SIZE = TRANSFER_OPERATION_SIZE * 100; // 100 записей за раз
    private static final int MAX_IDLE_SPINS = 100;
    private static final long PARK_NANOS = 1_000; // 1 микросекунда
    private static final int MAX_STAMP_ATTEMPTS = 1000;

    public static void main(String[] args) {
        log.info("Starting Ledger Service Application...");

        try {
            // 1. Создаем off-heap память для MWSR buffer
            Arena mwsrArena = Arena.ofShared();
            long mwsrBufferSize = MWSR_BUFFER_CAPACITY * TRANSFER_OPERATION_SIZE;
            MemorySegment mwsrSegment = mwsrArena.allocate(mwsrBufferSize, 64);
            MWSRRingBufferHandler mwsrBuffer = new MWSRRingBufferHandler(mwsrSegment);
            log.info("Created MWSR buffer: {} bytes ({} records)",
                mwsrBufferSize, MWSR_BUFFER_CAPACITY);

            // 2. Создаем SWSR buffers для каждой партиции
            Arena[] sswrArenas = new Arena[TOTAL_PARTITIONS];
            SWSRRingBufferHandler[] partitionBuffers = new SWSRRingBufferHandler[TOTAL_PARTITIONS];
            long sswrBufferSize = SWSR_BUFFER_CAPACITY * TRANSFER_OPERATION_SIZE;

            for (int i = 0; i < TOTAL_PARTITIONS; i++) {
                sswrArenas[i] = Arena.ofShared();
                MemorySegment segment = sswrArenas[i].allocate(sswrBufferSize, 64);
                partitionBuffers[i] = new SWSRRingBufferHandler(segment, false, false);
            }
            log.info("Created {} SWSR partition buffers: {} bytes each ({} records)",
                TOTAL_PARTITIONS, sswrBufferSize, SWSR_BUFFER_CAPACITY);

            // 3. Создаем процессор для маршрутизации по партициям
            PartitionRoutingRingBufferProcessor routingProcessor = new PartitionRoutingRingBufferProcessor(
                partitionBuffers,
                TOTAL_PARTITIONS,
                MAX_STAMP_ATTEMPTS
            );

            // 4. Создаем и запускаем MWSREventLoop
            MWSREventLoop eventLoop = new MWSREventLoop(
                mwsrBuffer,
                routingProcessor,
                EXPECTED_BATCH_SIZE,
                TRANSFER_STAMP_SIZE,
                MAX_IDLE_SPINS,
                PARK_NANOS
            );

            Thread eventLoopThread = new Thread(eventLoop, "MWSR-EventLoop");
            eventLoopThread.start();
            log.info("Started MWSR EventLoop");

            // 5. Создаем и запускаем Netty сервер
            NettyTransferServer nettyServer = new NettyTransferServer(
                NETTY_PORT,
                NETTY_WORKER_THREADS,
                mwsrBuffer
            );

            nettyServer.start();
            log.info("Started Netty server on port {} with {} worker threads",
                NETTY_PORT, NETTY_WORKER_THREADS);

            // 6. Регистрируем shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutdown hook triggered");

                // Останавливаем Netty сервер
                nettyServer.shutdown();

                // Останавливаем EventLoop
                eventLoop.stop();
                try {
                    eventLoopThread.join(5000);
                } catch (InterruptedException e) {
                    log.warn("Interrupted waiting for EventLoop to stop", e);
                }

                // Закрываем арены
                mwsrArena.close();
                for (Arena arena : sswrArenas) {
                    arena.close();
                }

                log.info("Application shut down complete");
            }));

            log.info("Ledger Service Application started successfully");
            log.info("Configuration:");
            log.info("  - Netty port: {}", NETTY_PORT);
            log.info("  - Netty workers: {}", NETTY_WORKER_THREADS);
            log.info("  - Total partitions: {}", TOTAL_PARTITIONS);
            log.info("  - MWSR buffer: {} records", MWSR_BUFFER_CAPACITY);
            log.info("  - SWSR buffer per partition: {} records", SWSR_BUFFER_CAPACITY);

            // Ждем завершения
            nettyServer.awaitShutdown();

        } catch (Exception e) {
            log.error("Failed to start Ledger Service Application", e);
            System.exit(1);
        }
    }
}
