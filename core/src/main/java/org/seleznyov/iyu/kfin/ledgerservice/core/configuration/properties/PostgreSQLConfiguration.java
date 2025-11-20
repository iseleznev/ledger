package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

/**
 * PostgreSQL configuration including HikariCP pool settings.
 */
public record PostgreSQLConfiguration(
    // Worker configuration
    int workerThreadsPerStripePipelineCount,
    int stageTablesPerWorkerThreadCount,
    int copyThreadsCount,
    int batchRecordsCount,
    int maxIdleSpins,
    long parkNanos,
    long waitingEmptyRingBufferNanos,
    int emptyIterationsYieldRetries,

    // Connection settings
    String url,
    String databaseName,
    String username,
    String password,
    String host,

    // HikariCP pool settings (nullable - будут использованы defaults если null)
    Integer minPoolSize,              // Default: workerThreadsCount + 2
    Integer maxPoolSize,              // Default: workerThreadsCount * 2 + 5
    Long connectionTimeoutMs,         // Default: 30000 (30 sec)
    Long maxLifetimeMs,               // Default: 1800000 (30 min)
    Long idleTimeoutMs,               // Default: 600000 (10 min)

    // Dedicated connections per worker (recommended for high throughput)
    Boolean useDedicatedConnections   // Default: true
) {

    /**
     * Constructor with default HikariCP settings.
     */
    public PostgreSQLConfiguration(
        int workerThreadsCount,
        int stageTablesPerWorkerThreadCount,
        int copyThreadsCount,
        int batchRecordsCount,
        long waitingEmptyRingBufferNanos,
        int emptyIterationsYieldRetries,
        String url,
        String databaseName,
        String username,
        String password,
        String host
    ) {
        this(
            workerThreadsCount,
            stageTablesPerWorkerThreadCount,
            copyThreadsCount,
            batchRecordsCount,
            waitingEmptyRingBufferNanos,
            emptyIterationsYieldRetries,
            url,
            databaseName,
            username,
            password,
            host,
            null,  // Use default minPoolSize
            null,  // Use default maxPoolSize
            null,  // Use default connectionTimeout
            null,  // Use default maxLifetime
            null,  // Use default idleTimeout
            true   // Use dedicated connections by default
        );
    }

    /**
     * Returns whether to use dedicated connections (default: true).
     */
    public boolean useDedicatedConnections() {
        return useDedicatedConnections != null ? useDedicatedConnections : true;
    }
}
