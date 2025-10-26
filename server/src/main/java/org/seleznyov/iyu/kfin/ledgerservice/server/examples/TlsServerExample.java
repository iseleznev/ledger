package org.seleznyov.iyu.kfin.ledgerservice.server.examples;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsConfig;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.NettyTransferServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferStampConstants.STAMP_SIZE;

/**
 * Example: Starting Ledger Server with TLS 1.3.
 *
 * This example demonstrates:
 * - TLS 1.3 configuration
 * - Server startup with TLS enabled
 * - Certificate loading
 *
 * Before running, generate certificates:
 *   ./generate-dev-certs.sh
 *
 * Then start the server:
 *   java TlsServerExample
 *
 * Test the TLS connection:
 *   openssl s_client -connect localhost:8443 -CAfile ./certs/ca.crt
 */
public class TlsServerExample {

    private static final Logger log = LoggerFactory.getLogger(TlsServerExample.class);

    // Configuration
    private static final int TLS_PORT = 8443;  // Standard HTTPS port
    private static final int WORKER_THREADS = 4;
    private static final int RING_BUFFER_CAPACITY = 10000;

    public static void main(String[] args) throws Exception {
        log.info("==============================================");
        log.info("Ledger Service - TLS 1.3 Example");
        log.info("==============================================");

        // Check if certificates exist
        File serverCert = new File("./certs/server.crt");
        File serverKey = new File("./certs/server.key");
        File caCert = new File("./certs/ca.crt");

        if (!serverCert.exists() || !serverKey.exists()) {
            log.error("Certificates not found!");
            log.error("Please generate development certificates first:");
            log.error("  ./generate-dev-certs.sh");
            System.exit(1);
        }

        log.info("Certificates found:");
        log.info("  Server cert: {}", serverCert.getAbsolutePath());
        log.info("  Server key:  {}", serverKey.getAbsolutePath());
        log.info("  CA cert:     {}", caCert.getAbsolutePath());
        log.info("");

        // Create TLS configuration
        TlsConfig tlsConfig = createTlsConfig(serverCert, serverKey, caCert);
        log.info("TLS configuration: {}", tlsConfig);
        log.info("");

        // Create MWSR ring buffer
        Arena arena = Arena.ofShared();
        MemorySegment segment = arena.allocate(STAMP_SIZE * RING_BUFFER_CAPACITY);
        MWSRRingBufferHandler ringBuffer = new MWSRRingBufferHandler(segment);

        // Create and start server with TLS
        NettyTransferServer server = new NettyTransferServer(
            TLS_PORT,
            WORKER_THREADS,
            ringBuffer,
            tlsConfig  // Enable TLS
        );

        // Add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down server...");
            server.shutdown();
            arena.close();
        }));

        log.info("Starting TLS server on port {}...", TLS_PORT);
        server.start();

        log.info("");
        log.info("==============================================");
        log.info("Server started successfully with TLS 1.3!");
        log.info("==============================================");
        log.info("");
        log.info("Test the connection:");
        log.info("  openssl s_client -connect localhost:{} -CAfile ./certs/ca.crt", TLS_PORT);
        log.info("");
        log.info("Press Ctrl+C to stop");
        log.info("");

        server.awaitShutdown();
    }

    /**
     * Creates TLS configuration based on command-line arguments or defaults.
     */
    private static TlsConfig createTlsConfig(File serverCert, File serverKey, File caCert) {
        // Option 1: Simple server TLS (no client authentication)
        return TlsConfig.createServerConfig(
            serverCert,
            serverKey,
            null  // No password for development certs
        );

        // Option 2: Mutual TLS (require client certificates)
        // Uncomment to enable mTLS:
        /*
        return TlsConfig.createMutualTlsConfig(
            serverCert,
            serverKey,
            null,     // No password
            caCert    // CA cert for validating client certificates
        );
        */

        // Option 3: Custom configuration
        /*
        return new TlsConfig.Builder()
            .tlsEnabled(true)
            .certificateChain(serverCert)
            .privateKey(serverKey, null)
            .clientAuth(false, null)      // No client auth
            .ocspStapling(true)           // Enable OCSP
            .sessionCache(20480, 3600)    // 20MB cache, 1h timeout
            .handshakeTimeout(10000)      // 10 seconds
            .build();
        */
    }
}