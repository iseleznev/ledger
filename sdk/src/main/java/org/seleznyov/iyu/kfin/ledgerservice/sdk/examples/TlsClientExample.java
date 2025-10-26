package org.seleznyov.iyu.kfin.ledgerservice.sdk.examples;

import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsConfig;
import org.seleznyov.iyu.kfin.ledgerservice.sdk.NettyTransferClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Example: Connecting to Ledger Server with TLS 1.3.
 *
 * This example demonstrates:
 * - TLS 1.3 client configuration
 * - Server certificate validation
 * - Secure communication
 *
 * Before running:
 * 1. Generate certificates: ./generate-dev-certs.sh
 * 2. Start TLS server: java TlsServerExample
 * 3. Run this client: java TlsClientExample
 */
public class TlsClientExample {

    private static final Logger log = LoggerFactory.getLogger(TlsClientExample.class);

    // Configuration
    private static final String SERVER_HOST = "localhost";
    private static final int SERVER_PORT = 8443;  // TLS port

    public static void main(String[] args) throws Exception {
        log.info("==============================================");
        log.info("Ledger Client - TLS 1.3 Example");
        log.info("==============================================");

        // Check if CA certificate exists
        File caCert = new File("./certs/ca.crt");
        File clientCert = new File("./certs/client.crt");
        File clientKey = new File("./certs/client.key");

        if (!caCert.exists()) {
            log.error("CA certificate not found!");
            log.error("Please generate development certificates first:");
            log.error("  ./generate-dev-certs.sh");
            System.exit(1);
        }

        log.info("Certificates found:");
        log.info("  CA cert:     {}", caCert.getAbsolutePath());
        if (clientCert.exists()) {
            log.info("  Client cert: {}", clientCert.getAbsolutePath());
            log.info("  Client key:  {}", clientKey.getAbsolutePath());
        }
        log.info("");

        // Create TLS configuration
        TlsConfig tlsConfig = createTlsConfig(caCert, clientCert, clientKey);
        log.info("TLS configuration: {}", tlsConfig);
        log.info("");

        // Create client with TLS
        NettyTransferClient client = new NettyTransferClient(
            SERVER_HOST,
            SERVER_PORT,
            tlsConfig  // Enable TLS
        );

        try {
            log.info("Connecting to {}:{} with TLS 1.3...", SERVER_HOST, SERVER_PORT);
            client.connect();
            log.info("Connected successfully!");
            log.info("");

            // Send test transfer request
            sendTestTransfer(client);

            // Wait a bit to receive response
            Thread.sleep(2000);

        } finally {
            client.disconnect();
            log.info("");
            log.info("==============================================");
            log.info("Client disconnected");
            log.info("==============================================");
        }
    }

    /**
     * Creates TLS configuration for client.
     */
    private static TlsConfig createTlsConfig(File caCert, File clientCert, File clientKey) {
        // Option 1: Simple client TLS (server validation only)
        return TlsConfig.createClientConfig(caCert);

        // Option 2: Mutual TLS (client presents certificate)
        // Uncomment to enable mTLS:
        /*
        if (clientCert.exists() && clientKey.exists()) {
            return TlsConfig.createMutualTlsClientConfig(
                clientCert,
                clientKey,
                null,    // No password
                caCert   // CA cert for server validation
            );
        } else {
            return TlsConfig.createClientConfig(caCert);
        }
        */

        // Option 3: Custom configuration
        /*
        return new TlsConfig.Builder()
            .tlsEnabled(true)
            .trustCertificate(caCert)
            .handshakeTimeout(10000)  // 10 seconds
            .build();
        */
    }

    /**
     * Sends a test transfer request.
     */
    private static void sendTestTransfer(NettyTransferClient client) {
        UUID debitAccount = UUID.randomUUID();
        UUID creditAccount = UUID.randomUUID();
        UUID transferId = UUID.randomUUID();
        UUID idempotencyKey = UUID.randomUUID();

        log.info("Sending test transfer request:");
        log.info("  Debit account:  {}", debitAccount);
        log.info("  Credit account: {}", creditAccount);
        log.info("  Amount:         1000 USD");
        log.info("  Transfer ID:    {}", transferId);
        log.info("");

        CompletableFuture<Boolean> result = client.sendTransferRequest(
            1000,                         // amount (10.00 USD in cents)
            debitAccount,                 // debit account
            creditAccount,                // credit account
            System.currentTimeMillis(),   // created at
            transferId,                   // transfer ID
            idempotencyKey,               // idempotency key
            840                           // currency code (USD)
        );

        result.whenComplete((success, error) -> {
            if (error != null) {
                log.error("Transfer request failed", error);
            } else if (success) {
                log.info("Transfer request completed successfully");
            } else {
                log.warn("Transfer request rejected");
            }
        });

        log.info("Transfer request sent (encrypted with TLS 1.3)");
    }
}