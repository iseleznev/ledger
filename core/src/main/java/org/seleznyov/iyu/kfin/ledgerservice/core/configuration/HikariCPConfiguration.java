package org.seleznyov.iyu.kfin.ledgerservice.core.configuration;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.PostgreSQLConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * HikariCP Connection Pool configuration для PostgreSQL.
 *
 * Оптимизирован для high-throughput COPY operations в Ledger Service.
 */
public class HikariCPConfiguration {

    private static final Logger log = LoggerFactory.getLogger(HikariCPConfiguration.class);

    /**
     * Создает оптимально настроенный HikariCP pool для PostgreSQL COPY operations.
     *
     * @param config PostgreSQL configuration
     * @return настроенный HikariDataSource
     */
    public static HikariDataSource createDataSource(PostgreSQLConfiguration config) {
        log.info("Creating HikariCP DataSource with config: {}", config);

        HikariConfig hikariConfig = new HikariConfig();

        // ============================================================
        // BASIC CONNECTION SETTINGS
        // ============================================================

        hikariConfig.setJdbcUrl(config.url());
        hikariConfig.setUsername(config.username());
        hikariConfig.setPassword(config.password());
        hikariConfig.setDriverClassName("org.postgresql.Driver");

        // ============================================================
        // POOL SIZE CONFIGURATION
        // ============================================================

        // Минимум: 1 connection per worker + запас для metadata queries
        int minPoolSize = config.minPoolSize() != null
            ? config.minPoolSize()
            : config.workerThreadsPerStripePipelineCount() + 2;

        // Максимум: workers + буфер для пиковой нагрузки
        int maxPoolSize = config.maxPoolSize() != null
            ? config.maxPoolSize()
            : config.workerThreadsPerStripePipelineCount() * 2 + 5;

        hikariConfig.setMinimumIdle(minPoolSize);
        hikariConfig.setMaximumPoolSize(maxPoolSize);

        log.info("Pool sizing: min={}, max={}", minPoolSize, maxPoolSize);

        // ============================================================
        // CONNECTION TIMEOUT & LIFECYCLE
        // ============================================================

        // Как долго ждать connection из пула
        long connectionTimeout = config.connectionTimeoutMs() != null
            ? config.connectionTimeoutMs()
            : 30_000L;
        hikariConfig.setConnectionTimeout(connectionTimeout);

        // Максимальное время жизни connection (30 минут)
        // Периодически пересоздаём для избежания stale connections
        long maxLifetime = config.maxLifetimeMs() != null
            ? config.maxLifetimeMs()
            : 1_800_000L;
        hikariConfig.setMaxLifetime(maxLifetime);

        // Idle timeout - не закрываем idle connections слишком быстро
        long idleTimeout = config.idleTimeoutMs() != null
            ? config.idleTimeoutMs()
            : 600_000L;
        hikariConfig.setIdleTimeout(idleTimeout);

        // ============================================================
        // CONNECTION VALIDATION
        // ============================================================

        // Проверяем connection перед использованием
        hikariConfig.setConnectionTestQuery("SELECT 1");

        // ============================================================
        // PERFORMANCE OPTIMIZATIONS FOR COPY OPERATIONS
        // ============================================================

        // Отключаем auto-commit (мы делаем manual commit для COPY)
        hikariConfig.setAutoCommit(false);

        // Read-only = false (мы пишем в БД)
        hikariConfig.setReadOnly(false);

        // Изоляция транзакций
        hikariConfig.setTransactionIsolation("TRANSACTION_READ_COMMITTED");

        // ============================================================
        // POSTGRESQL-SPECIFIC SETTINGS
        // ============================================================

        // Увеличиваем network buffer для больших COPY операций
        hikariConfig.addDataSourceProperty("socketTimeout", "300"); // 5 minutes
        hikariConfig.addDataSourceProperty("tcpKeepAlive", "true");
        hikariConfig.addDataSourceProperty("sendBufferSize", "1048576"); // 1MB
        hikariConfig.addDataSourceProperty("receiveBufferSize", "1048576"); // 1MB

        // Отключаем prepared statement cache (не нужен для COPY)
        hikariConfig.addDataSourceProperty("preparedStatementCacheQueries", "0");

        // Binary transfer для производительности
        hikariConfig.addDataSourceProperty("binaryTransfer", "true");

        // Rewrite batched inserts (не применимо к COPY, но полезно для обычных inserts)
        hikariConfig.addDataSourceProperty("reWriteBatchedInserts", "true");

        // ============================================================
        // LEAK DETECTION (для debugging)
        // ============================================================

        // Обнаруживает connection leaks (connections не возвращённые в пул)
        hikariConfig.setLeakDetectionThreshold(60_000); // 60 seconds

        // ============================================================
        // POOL NAMING & METRICS
        // ============================================================

        hikariConfig.setPoolName("LedgerService-PostgreSQL-Pool");

        // Включить JMX metrics для мониторинга
        hikariConfig.setRegisterMbeans(true);

        log.info("HikariCP DataSource configured successfully");

        return new HikariDataSource(hikariConfig);
    }
}