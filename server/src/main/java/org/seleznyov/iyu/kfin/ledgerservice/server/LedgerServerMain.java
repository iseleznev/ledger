package org.seleznyov.iyu.kfin.ledgerservice.server;

import org.seleznyov.iyu.kfin.ledgerservice.core.bootstrap.LedgerServiceBootstrap;
import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsConfig;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.NettyTransferServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

/**
 * Главный класс для запуска Ledger Service с полной инициализацией.
 *
 * Использует:
 * - LedgerServiceBootstrap для инициализации core компонентов
 * - Конфигурацию из application.yaml
 * - Netty сервер для приема запросов
 * - Опциональный TLS 1.3
 *
 * Запуск:
 *   java -jar ledger-service.jar
 *   java -Dledger.config.path=/path/to/config.yaml -jar ledger-service.jar
 */
public class LedgerServerMain {

    private static final Logger log = LoggerFactory.getLogger(LedgerServerMain.class);

    // Netty configuration
    private static final int DEFAULT_PORT = 8080;
    private static final int DEFAULT_WORKER_THREADS = 4;

    public static void main(String[] args) {
        log.info("╔════════════════════════════════════════════════════════════╗");
        log.info("║          Ledger Service - Starting Application            ║");
        log.info("╚════════════════════════════════════════════════════════════╝");

        try {
            // 1. Initialize Bootstrap (loads configuration, creates buffers, actors, etc.)
            log.info("Step 1: Initializing Ledger Service Bootstrap...");
            LedgerServiceBootstrap bootstrap = new LedgerServiceBootstrap();
            bootstrap.initialize();
            bootstrap.registerShutdownHook();

            // 2. Start Bootstrap components (event loops, actors, writers)
            log.info("Step 2: Starting Bootstrap components...");
            bootstrap.start();

            // 3. Configure and start Netty server
            log.info("Step 3: Starting Netty server...");
            int port = getPort();
            int workerThreads = getWorkerThreads();
            TlsConfig tlsConfig = getTlsConfig();

            NettyTransferServer nettyServer = new NettyTransferServer(
                port,
                workerThreads,
                bootstrap.getTransferRequestsBuffer(),
                tlsConfig
            );

            // Add shutdown hook for Netty
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutting down Netty server...");
                nettyServer.shutdown();
            }, "netty-shutdown-hook"));

            nettyServer.start();

            log.info("╔════════════════════════════════════════════════════════════╗");
            log.info("║      Ledger Service Started Successfully!                 ║");
            log.info("║                                                            ║");
            log.info("║  Port:            {}                                      ║", port);
            log.info("║  Worker Threads:  {}                                        ║", workerThreads);
            log.info("║  TLS Enabled:     {}                                   ║", tlsConfig != null);
            log.info("║  Partitions:      {}                                       ║", bootstrap.getConfig().accountsPartitionsCount());
            log.info("║                                                            ║");
            log.info("║  Press Ctrl+C to stop                                     ║");
            log.info("╚════════════════════════════════════════════════════════════╝");

            // Wait for shutdown
            nettyServer.awaitShutdown();

        } catch (Exception e) {
            log.error("Fatal error starting Ledger Service", e);
            System.exit(1);
        }
    }

    /**
     * Получает порт из системных свойств или использует дефолтный.
     */
    private static int getPort() {
        String portStr = System.getProperty("ledger.server.port");
        if (portStr != null) {
            try {
                return Integer.parseInt(portStr);
            } catch (NumberFormatException e) {
                log.warn("Invalid port number: {}, using default {}", portStr, DEFAULT_PORT);
            }
        }
        return DEFAULT_PORT;
    }

    /**
     * Получает количество worker threads из системных свойств.
     */
    private static int getWorkerThreads() {
        String threadsStr = System.getProperty("ledger.server.workers");
        if (threadsStr != null) {
            try {
                return Integer.parseInt(threadsStr);
            } catch (NumberFormatException e) {
                log.warn("Invalid worker threads: {}, using default {}", threadsStr, DEFAULT_WORKER_THREADS);
            }
        }
        return DEFAULT_WORKER_THREADS;
    }

    /**
     * Создает TLS конфигурацию если включено через системные свойства.
     */
    private static TlsConfig getTlsConfig() {
        String tlsEnabled = System.getProperty("ledger.tls.enabled");
        if (!"true".equalsIgnoreCase(tlsEnabled)) {
            log.info("TLS is disabled");
            return null;
        }

        // Read certificate paths from system properties
        String certPath = System.getProperty("ledger.tls.cert", "./certs/server.crt");
        String keyPath = System.getProperty("ledger.tls.key", "./certs/server.key");
        String keyPassword = System.getProperty("ledger.tls.key.password");

        File certFile = new File(certPath);
        File keyFile = new File(keyPath);

        if (!certFile.exists() || !keyFile.exists()) {
            log.error("TLS is enabled but certificate files not found:");
            log.error("  Certificate: {} (exists: {})", certPath, certFile.exists());
            log.error("  Private key: {} (exists: {})", keyPath, keyFile.exists());
            log.error("Please generate certificates or disable TLS");
            throw new IllegalStateException("TLS certificate files not found");
        }

        log.info("Creating TLS configuration:");
        log.info("  Certificate: {}", certPath);
        log.info("  Private key: {}", keyPath);

        return TlsConfig.createServerConfig(certFile, keyFile, keyPassword);
    }
}