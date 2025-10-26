package org.seleznyov.iyu.kfin.ledgerservice.core.tls;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Utility for generating self-signed certificates for development and testing.
 *
 * WARNING: Self-signed certificates should NEVER be used in production!
 * For production, use certificates from a trusted Certificate Authority (CA) like:
 * - Let's Encrypt (free, automated)
 * - DigiCert, GlobalSign, etc. (commercial)
 * - Internal corporate CA
 *
 * This class uses OpenSSL commands to generate:
 * - Certificate Authority (CA) certificate
 * - Server certificate signed by CA
 * - Client certificate signed by CA (for mutual TLS)
 */
public class CertificateGenerator {

    private static final Logger log = LoggerFactory.getLogger(CertificateGenerator.class);

    /**
     * Generates all certificates needed for TLS development.
     *
     * This creates:
     * 1. CA certificate (ca.crt + ca.key)
     * 2. Server certificate (server.crt + server.key)
     * 3. Client certificate (client.crt + client.key)
     *
     * All certificates are stored in the specified directory.
     *
     * @param certDir Directory to store certificates
     * @param hostname Server hostname (e.g., "localhost", "ledger.example.com")
     * @throws IOException if certificate generation fails
     */
    public static void generateDevelopmentCertificates(String certDir, String hostname) throws IOException {
        log.info("============================================");
        log.info("Generating development TLS certificates");
        log.info("Directory: {}", certDir);
        log.info("Hostname: {}", hostname);
        log.info("============================================");

        // Create certificate directory
        Path certPath = Paths.get(certDir);
        Files.createDirectories(certPath);

        // Generate CA certificate
        generateCACertificate(certPath);

        // Generate server certificate
        generateServerCertificate(certPath, hostname);

        // Generate client certificate
        generateClientCertificate(certPath);

        log.info("============================================");
        log.info("Certificate generation complete!");
        log.info("============================================");
        log.info("");
        log.info("Generated files:");
        log.info("  CA:     {}/ca.crt, {}/ca.key", certDir, certDir);
        log.info("  Server: {}/server.crt, {}/server.key", certDir, certDir);
        log.info("  Client: {}/client.crt, {}/client.key", certDir, certDir);
        log.info("");
        log.info("Usage in code:");
        log.info("  // Server with TLS");
        log.info("  TlsConfig serverConfig = TlsConfig.createServerConfig(");
        log.info("      new File(\"{}/server.crt\"),", certDir);
        log.info("      new File(\"{}/server.key\"),", certDir);
        log.info("      null  // no password");
        log.info("  );");
        log.info("");
        log.info("  // Client with TLS");
        log.info("  TlsConfig clientConfig = TlsConfig.createClientConfig(");
        log.info("      new File(\"{}/ca.crt\")", certDir);
        log.info("  );");
        log.info("");
        log.info("WARNING: These are self-signed certificates for development only!");
        log.info("         DO NOT use in production!");
    }

    /**
     * Generates a Certificate Authority (CA) certificate.
     *
     * This CA will be used to sign both server and client certificates.
     */
    private static void generateCACertificate(Path certDir) throws IOException {
        log.info("Step 1/3: Generating CA certificate...");

        Path caKey = certDir.resolve("ca.key");
        Path caCrt = certDir.resolve("ca.crt");

        // Generate CA private key (RSA 4096-bit)
        String[] caKeyCmd = {
            "openssl", "genrsa",
            "-out", caKey.toString(),
            "4096"
        };
        executeCommand(caKeyCmd, "CA private key generation");

        // Generate self-signed CA certificate (valid for 10 years)
        String[] caCrtCmd = {
            "openssl", "req", "-x509", "-new",
            "-nodes",
            "-key", caKey.toString(),
            "-sha256",
            "-days", "3650",
            "-out", caCrt.toString(),
            "-subj", "/C=US/ST=CA/L=SanFrancisco/O=LedgerService/OU=Development/CN=LedgerService Dev CA"
        };
        executeCommand(caCrtCmd, "CA certificate generation");

        log.info("CA certificate generated successfully");
    }

    /**
     * Generates a server certificate signed by the CA.
     */
    private static void generateServerCertificate(Path certDir, String hostname) throws IOException {
        log.info("Step 2/3: Generating server certificate...");

        Path serverKey = certDir.resolve("server.key");
        Path serverCsr = certDir.resolve("server.csr");
        Path serverCrt = certDir.resolve("server.crt");
        Path serverExt = certDir.resolve("server.ext");

        // Generate server private key (RSA 2048-bit)
        String[] serverKeyCmd = {
            "openssl", "genrsa",
            "-out", serverKey.toString(),
            "2048"
        };
        executeCommand(serverKeyCmd, "Server private key generation");

        // Generate Certificate Signing Request (CSR)
        String[] serverCsrCmd = {
            "openssl", "req", "-new",
            "-key", serverKey.toString(),
            "-out", serverCsr.toString(),
            "-subj", String.format("/C=US/ST=CA/L=SanFrancisco/O=LedgerService/OU=Development/CN=%s", hostname)
        };
        executeCommand(serverCsrCmd, "Server CSR generation");

        // Create extension file for Subject Alternative Name (SAN)
        // SAN is required for TLS 1.3
        String extContent = String.format(
            "subjectAltName = DNS:%s,DNS:localhost,IP:127.0.0.1\n" +
            "extendedKeyUsage = serverAuth\n" +
            "keyUsage = digitalSignature, keyEncipherment\n",
            hostname
        );
        Files.writeString(serverExt, extContent);

        // Sign server certificate with CA (valid for 1 year)
        Path caKey = certDir.resolve("ca.key");
        Path caCrt = certDir.resolve("ca.crt");

        String[] serverCrtCmd = {
            "openssl", "x509", "-req",
            "-in", serverCsr.toString(),
            "-CA", caCrt.toString(),
            "-CAkey", caKey.toString(),
            "-CAcreateserial",
            "-out", serverCrt.toString(),
            "-days", "365",
            "-sha256",
            "-extfile", serverExt.toString()
        };
        executeCommand(serverCrtCmd, "Server certificate signing");

        // Clean up temporary files
        Files.deleteIfExists(serverCsr);
        Files.deleteIfExists(serverExt);
        Files.deleteIfExists(certDir.resolve("ca.srl"));

        log.info("Server certificate generated successfully");
    }

    /**
     * Generates a client certificate signed by the CA.
     * Used for mutual TLS (mTLS) authentication.
     */
    private static void generateClientCertificate(Path certDir) throws IOException {
        log.info("Step 3/3: Generating client certificate...");

        Path clientKey = certDir.resolve("client.key");
        Path clientCsr = certDir.resolve("client.csr");
        Path clientCrt = certDir.resolve("client.crt");
        Path clientExt = certDir.resolve("client.ext");

        // Generate client private key (RSA 2048-bit)
        String[] clientKeyCmd = {
            "openssl", "genrsa",
            "-out", clientKey.toString(),
            "2048"
        };
        executeCommand(clientKeyCmd, "Client private key generation");

        // Generate Certificate Signing Request (CSR)
        String[] clientCsrCmd = {
            "openssl", "req", "-new",
            "-key", clientKey.toString(),
            "-out", clientCsr.toString(),
            "-subj", "/C=US/ST=CA/L=SanFrancisco/O=LedgerService/OU=Development/CN=LedgerService Client"
        };
        executeCommand(clientCsrCmd, "Client CSR generation");

        // Create extension file for client authentication
        String extContent = "extendedKeyUsage = clientAuth\nkeyUsage = digitalSignature\n";
        Files.writeString(clientExt, extContent);

        // Sign client certificate with CA (valid for 1 year)
        Path caKey = certDir.resolve("ca.key");
        Path caCrt = certDir.resolve("ca.crt");

        String[] clientCrtCmd = {
            "openssl", "x509", "-req",
            "-in", clientCsr.toString(),
            "-CA", caCrt.toString(),
            "-CAkey", caKey.toString(),
            "-CAcreateserial",
            "-out", clientCrt.toString(),
            "-days", "365",
            "-sha256",
            "-extfile", clientExt.toString()
        };
        executeCommand(clientCrtCmd, "Client certificate signing");

        // Clean up temporary files
        Files.deleteIfExists(clientCsr);
        Files.deleteIfExists(clientExt);
        Files.deleteIfExists(certDir.resolve("ca.srl"));

        log.info("Client certificate generated successfully");
    }

    /**
     * Executes an OpenSSL command.
     */
    private static void executeCommand(String[] command, String description) throws IOException {
        try {
            log.debug("Executing: {}", String.join(" ", command));

            ProcessBuilder pb = new ProcessBuilder(command);
            pb.redirectErrorStream(true);
            Process process = pb.start();

            // Read output
            String output = new String(process.getInputStream().readAllBytes());

            int exitCode = process.waitFor();

            if (exitCode != 0) {
                log.error("Command failed: {}", description);
                log.error("Output: {}", output);
                throw new IOException(description + " failed with exit code " + exitCode);
            }

            log.debug("{} succeeded", description);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Command interrupted: " + description, e);
        }
    }

    /**
     * Main method for standalone certificate generation.
     *
     * Usage:
     * java CertificateGenerator [cert-dir] [hostname]
     *
     * Example:
     * java CertificateGenerator ./certs localhost
     */
    public static void main(String[] args) {
        String certDir = args.length > 0 ? args[0] : "./certs";
        String hostname = args.length > 1 ? args[1] : "localhost";

        try {
            generateDevelopmentCertificates(certDir, hostname);
            System.exit(0);
        } catch (Exception e) {
            log.error("Certificate generation failed", e);
            System.exit(1);
        }
    }
}