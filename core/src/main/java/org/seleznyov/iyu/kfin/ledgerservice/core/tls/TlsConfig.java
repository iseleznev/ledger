package org.seleznyov.iyu.kfin.ledgerservice.core.tls;

import java.io.File;
import java.util.Arrays;
import java.util.List;

/**
 * TLS 1.3 Configuration for Ledger Service.
 *
 * This class provides production-ready TLS settings including:
 * - TLS 1.3 protocol enforcement
 * - Modern cipher suites (AEAD only)
 * - Certificate management
 * - OCSP stapling support
 * - Session resumption (0-RTT)
 */
public class TlsConfig {

    // TLS Protocol Configuration
    private static final String TLS_PROTOCOL_VERSION = "TLSv1.3";

    // Production-grade cipher suites (TLS 1.3)
    // These are AEAD (Authenticated Encryption with Associated Data) ciphers
    // providing both confidentiality and authenticity
    private static final List<String> TLS_13_CIPHER_SUITES = Arrays.asList(
        "TLS_AES_256_GCM_SHA384",          // AES-256 with GCM mode (highest security)
        "TLS_CHACHA20_POLY1305_SHA256",    // ChaCha20-Poly1305 (mobile-optimized)
        "TLS_AES_128_GCM_SHA256"           // AES-128 with GCM (fallback)
    );

    // Server configuration
    private final boolean tlsEnabled;
    private final File certificateChainFile;  // Server certificate + intermediate CAs
    private final File privateKeyFile;        // Server private key (PKCS#8)
    private final String privateKeyPassword;  // Optional password for encrypted keys

    // Client authentication (mTLS)
    private final boolean clientAuthRequired;
    private final File trustCertificateFile;  // CA certificate for client validation

    // Advanced settings
    private final boolean ocspStaplingEnabled;  // OCSP stapling for certificate revocation
    private final long sessionCacheSize;        // Session cache for 0-RTT resumption
    private final long sessionTimeout;          // Session timeout in seconds
    private final int handshakeTimeoutMillis;   // Handshake timeout

    private TlsConfig(Builder builder) {
        this.tlsEnabled = builder.tlsEnabled;
        this.certificateChainFile = builder.certificateChainFile;
        this.privateKeyFile = builder.privateKeyFile;
        this.privateKeyPassword = builder.privateKeyPassword;
        this.clientAuthRequired = builder.clientAuthRequired;
        this.trustCertificateFile = builder.trustCertificateFile;
        this.ocspStaplingEnabled = builder.ocspStaplingEnabled;
        this.sessionCacheSize = builder.sessionCacheSize;
        this.sessionTimeout = builder.sessionTimeout;
        this.handshakeTimeoutMillis = builder.handshakeTimeoutMillis;
    }

    // Getters
    public boolean isTlsEnabled() {
        return tlsEnabled;
    }

    public File getCertificateChainFile() {
        return certificateChainFile;
    }

    public File getPrivateKeyFile() {
        return privateKeyFile;
    }

    public String getPrivateKeyPassword() {
        return privateKeyPassword;
    }

    public boolean isClientAuthRequired() {
        return clientAuthRequired;
    }

    public File getTrustCertificateFile() {
        return trustCertificateFile;
    }

    public boolean isOcspStaplingEnabled() {
        return ocspStaplingEnabled;
    }

    public long getSessionCacheSize() {
        return sessionCacheSize;
    }

    public long getSessionTimeout() {
        return sessionTimeout;
    }

    public int getHandshakeTimeoutMillis() {
        return handshakeTimeoutMillis;
    }

    public String getTlsProtocolVersion() {
        return TLS_PROTOCOL_VERSION;
    }

    public List<String> getCipherSuites() {
        return TLS_13_CIPHER_SUITES;
    }

    /**
     * Creates a production-ready TLS configuration for server.
     *
     * @param certChainFile Path to certificate chain file (PEM format)
     * @param privateKeyFile Path to private key file (PKCS#8 PEM format)
     * @param keyPassword Optional password for encrypted private key
     * @return TLS configuration
     */
    public static TlsConfig createServerConfig(File certChainFile, File privateKeyFile, String keyPassword) {
        return new Builder()
            .tlsEnabled(true)
            .certificateChain(certChainFile)
            .privateKey(privateKeyFile, keyPassword)
            .ocspStapling(true)
            .sessionCache(20480, 3600)  // 20MB cache, 1 hour timeout
            .handshakeTimeout(10000)     // 10 seconds
            .build();
    }

    /**
     * Creates a production-ready TLS configuration with mutual TLS (mTLS).
     *
     * @param certChainFile Path to server certificate chain
     * @param privateKeyFile Path to server private key
     * @param keyPassword Optional password for private key
     * @param trustCertFile Path to CA certificate for client validation
     * @return TLS configuration with client authentication
     */
    public static TlsConfig createMutualTlsConfig(File certChainFile, File privateKeyFile,
                                                   String keyPassword, File trustCertFile) {
        return new Builder()
            .tlsEnabled(true)
            .certificateChain(certChainFile)
            .privateKey(privateKeyFile, keyPassword)
            .clientAuth(true, trustCertFile)
            .ocspStapling(true)
            .sessionCache(20480, 3600)
            .handshakeTimeout(10000)
            .build();
    }

    /**
     * Creates a client TLS configuration for connecting to TLS-enabled server.
     *
     * @param trustCertFile Path to CA certificate for server validation
     * @return Client TLS configuration
     */
    public static TlsConfig createClientConfig(File trustCertFile) {
        return new Builder()
            .tlsEnabled(true)
            .trustCertificate(trustCertFile)
            .handshakeTimeout(10000)
            .build();
    }

    /**
     * Creates a client TLS configuration with mutual authentication.
     *
     * @param certChainFile Client certificate chain
     * @param privateKeyFile Client private key
     * @param keyPassword Optional password
     * @param trustCertFile CA certificate for server validation
     * @return Client TLS configuration with mutual auth
     */
    public static TlsConfig createMutualTlsClientConfig(File certChainFile, File privateKeyFile,
                                                         String keyPassword, File trustCertFile) {
        return new Builder()
            .tlsEnabled(true)
            .certificateChain(certChainFile)
            .privateKey(privateKeyFile, keyPassword)
            .trustCertificate(trustCertFile)
            .handshakeTimeout(10000)
            .build();
    }

    /**
     * Creates a disabled TLS configuration (for development/testing).
     *
     * @return TLS configuration with TLS disabled
     */
    public static TlsConfig createDisabledConfig() {
        return new Builder().tlsEnabled(false).build();
    }

    public static class Builder {
        private boolean tlsEnabled = false;
        private File certificateChainFile;
        private File privateKeyFile;
        private String privateKeyPassword;
        private boolean clientAuthRequired = false;
        private File trustCertificateFile;
        private boolean ocspStaplingEnabled = true;
        private long sessionCacheSize = 20480;  // 20MB default
        private long sessionTimeout = 3600;     // 1 hour default
        private int handshakeTimeoutMillis = 10000;  // 10 seconds default

        public Builder tlsEnabled(boolean enabled) {
            this.tlsEnabled = enabled;
            return this;
        }

        public Builder certificateChain(File certChainFile) {
            this.certificateChainFile = certChainFile;
            return this;
        }

        public Builder privateKey(File keyFile, String password) {
            this.privateKeyFile = keyFile;
            this.privateKeyPassword = password;
            return this;
        }

        public Builder clientAuth(boolean required, File trustCertFile) {
            this.clientAuthRequired = required;
            this.trustCertificateFile = trustCertFile;
            return this;
        }

        public Builder trustCertificate(File trustCertFile) {
            this.trustCertificateFile = trustCertFile;
            return this;
        }

        public Builder ocspStapling(boolean enabled) {
            this.ocspStaplingEnabled = enabled;
            return this;
        }

        public Builder sessionCache(long cacheSizeBytes, long timeoutSeconds) {
            this.sessionCacheSize = cacheSizeBytes;
            this.sessionTimeout = timeoutSeconds;
            return this;
        }

        public Builder handshakeTimeout(int timeoutMillis) {
            this.handshakeTimeoutMillis = timeoutMillis;
            return this;
        }

        public TlsConfig build() {
            if (tlsEnabled) {
                // Validate server configuration
                if (certificateChainFile != null || privateKeyFile != null) {
                    if (certificateChainFile == null || !certificateChainFile.exists()) {
                        throw new IllegalArgumentException("Certificate chain file must exist when TLS is enabled");
                    }
                    if (privateKeyFile == null || !privateKeyFile.exists()) {
                        throw new IllegalArgumentException("Private key file must exist when TLS is enabled");
                    }
                }

                // Validate client auth configuration
                if (clientAuthRequired && (trustCertificateFile == null || !trustCertificateFile.exists())) {
                    throw new IllegalArgumentException("Trust certificate file must exist when client auth is required");
                }
            }
            return new TlsConfig(this);
        }
    }

    @Override
    public String toString() {
        return "TlsConfig{" +
                "tlsEnabled=" + tlsEnabled +
                ", protocol=" + TLS_PROTOCOL_VERSION +
                ", cipherSuites=" + TLS_13_CIPHER_SUITES +
                ", clientAuthRequired=" + clientAuthRequired +
                ", ocspStaplingEnabled=" + ocspStaplingEnabled +
                ", sessionCacheSize=" + sessionCacheSize +
                ", sessionTimeout=" + sessionTimeout +
                ", handshakeTimeout=" + handshakeTimeoutMillis +
                '}';
    }
}