package org.seleznyov.iyu.kfin.ledgerservice.core.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Загрузчик конфигурации из YAML файлов без использования Spring.
 *
 * Использует Jackson для парсинга YAML, что дает:
 * - Лучшую производительность по сравнению с SnakeYAML
 * - Меньше уязвимостей безопасности
 * - Нативную поддержку Java Records (с Jackson 2.12+)
 * - Возможность использовать JSON вместо YAML при необходимости
 *
 * Поддерживает:
 * - Загрузку из classpath (application.yaml)
 * - Загрузку из файловой системы
 * - Профили окружения (dev, prod, etc.)
 * - Переопределение через системные свойства
 */
public class ConfigurationLoader {

    private static final Logger log = LoggerFactory.getLogger(ConfigurationLoader.class);

    private static final String DEFAULT_CONFIG_NAME = "application.yaml";
    private static final String CONFIG_PATH_PROPERTY = "ledger.config.path";

    // Jackson ObjectMapper для YAML
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

    /**
     * Загружает конфигурацию из YAML файла.
     *
     * Порядок поиска конфигурации:
     * 1. Системное свойство -Dledger.config.path=/path/to/config.yaml
     * 2. Файл ./config/application.yaml
     * 3. Файл ./application.yaml
     * 4. Classpath: /application.yaml
     *
     * @return конфигурация приложения
     * @throws IllegalStateException если конфигурация не найдена или невалидна
     */
    public static LedgerConfiguration loadConfiguration() {
        String configPath = findConfigurationFile();
        log.info("Loading configuration from: {}", configPath);

        try {
            LedgerConfiguration config = loadConfigurationFromPath(configPath);

            validateConfiguration(config);
            logConfiguration(config);

            return config;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load configuration from: " + configPath, e);
        }
    }

    /**
     * Загружает конфигурацию из указанного файла.
     */
    public static LedgerConfiguration loadConfiguration(String configPath) {
        log.info("Loading configuration from specified path: {}", configPath);

        try {
            LedgerConfiguration config = loadConfigurationFromPath(configPath);

            validateConfiguration(config);
            logConfiguration(config);

            return config;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load configuration from: " + configPath, e);
        }
    }

    /**
     * Ищет файл конфигурации в стандартных местах.
     */
    private static String findConfigurationFile() {
        // 1. Проверяем системное свойство
        String configPath = System.getProperty(CONFIG_PATH_PROPERTY);
        if (configPath != null) {
            Path path = Paths.get(configPath);
            if (Files.exists(path)) {
                return configPath;
            }
            log.warn("Configuration file specified in system property not found: {}", configPath);
        }

        // 2. Проверяем ./config/application.yaml
        Path configDir = Paths.get("config", DEFAULT_CONFIG_NAME);
        if (Files.exists(configDir)) {
            return configDir.toString();
        }

        // 3. Проверяем ./application.yaml
        Path currentDir = Paths.get(DEFAULT_CONFIG_NAME);
        if (Files.exists(currentDir)) {
            return currentDir.toString();
        }

        // 4. Используем classpath
        return "classpath:" + DEFAULT_CONFIG_NAME;
    }

    /**
     * Загружает конфигурацию из указанного пути.
     */
    private static LedgerConfiguration loadConfigurationFromPath(String configPath) throws IOException {
        try (InputStream inputStream = openInputStream(configPath)) {
            // Jackson автоматически обрабатывает вложенную структуру с root "ledger"
            ConfigWrapper wrapper = YAML_MAPPER.readValue(inputStream, ConfigWrapper.class);

            if (wrapper == null || wrapper.ledger() == null) {
                throw new IllegalArgumentException("Missing 'ledger' root configuration in YAML file");
            }

            return wrapper.ledger();
        }
    }

    /**
     * Wrapper для корневого элемента "ledger" в YAML.
     * Jackson требует структуру, соответствующую YAML.
     */
    private record ConfigWrapper(LedgerConfiguration ledger) {}

    /**
     * Открывает InputStream для конфигурационного файла.
     */
    private static InputStream openInputStream(String configPath) throws IOException {
        if (configPath.startsWith("classpath:")) {
            String resourcePath = configPath.substring("classpath:".length());
            InputStream stream = ConfigurationLoader.class.getResourceAsStream(resourcePath);
            if (stream == null) {
                throw new IOException("Configuration file not found in classpath: " + resourcePath);
            }
            return stream;
        } else {
            return new FileInputStream(configPath);
        }
    }

    /**
     * Валидирует конфигурацию.
     */
    private static void validateConfiguration(LedgerConfiguration config) {
        if (config == null) {
            throw new IllegalArgumentException("Configuration is null");
        }

        if (config.accountsPartitionsCount() <= 0) {
            throw new IllegalArgumentException("accountsPartitionsCount must be positive, got: " +
                config.accountsPartitionsCount());
        }

        // Проверка WAL конфигурации
        if (config.wal() != null) {
            if (config.wal().path() == null || config.wal().path().isEmpty()) {
                throw new IllegalArgumentException("WAL path cannot be null or empty");
            }
            if (config.wal().writeAttempts() <= 0) {
                throw new IllegalArgumentException("WAL writeAttempts must be positive");
            }
        }

        // Проверка Snapshot конфигурации
        if (config.snapshot() != null) {
            if (config.snapshot().path() == null || config.snapshot().path().isEmpty()) {
                throw new IllegalArgumentException("Snapshot path cannot be null or empty");
            }
        }

        // Проверка PostgreSQL конфигурации
        if (config.postgres() != null) {
            if (config.postgres().url() == null || config.postgres().url().isEmpty()) {
                throw new IllegalArgumentException("PostgreSQL URL cannot be null or empty");
            }
            if (config.postgres().maxConnections() <= 0) {
                throw new IllegalArgumentException("PostgreSQL maxConnections must be positive");
            }
        }

        // Проверка Ring Buffer конфигурации
        if (config.ringBuffer() != null) {
            if (config.ringBuffer().transferRequests() != null) {
                if (config.ringBuffer().transferRequests().capacity() <= 0) {
                    throw new IllegalArgumentException("Transfer requests buffer capacity must be positive");
                }
            }
        }

        log.info("Configuration validation passed");
    }

    /**
     * Логирует основные параметры конфигурации.
     */
    private static void logConfiguration(LedgerConfiguration config) {
        log.info("=== Ledger Configuration ===");
        log.info("Accounts Partitions: {}", config.accountsPartitionsCount());

        if (config.wal() != null) {
            log.info("WAL:");
            log.info("  Path: {}", config.wal().path());
            log.info("  Write Attempts: {}", config.wal().writeAttempts());
            log.info("  Max File Size: {} bytes", config.wal().maxFileSize());
        }

        if (config.snapshot() != null) {
            log.info("Snapshot:");
            log.info("  Path: {}", config.snapshot().path());
            log.info("  Write Attempts: {}", config.snapshot().writeAttempts());
        }

        if (config.postgres() != null) {
            log.info("PostgreSQL:");
            log.info("  URL: {}", config.postgres().url());
            log.info("  Username: {}", config.postgres().username());
            log.info("  Max Connections: {}", config.postgres().maxConnections());
            log.info("  Batch Size: {}", config.postgres().batchSize());
        }

        if (config.ringBuffer() != null && config.ringBuffer().transferRequests() != null) {
            log.info("Transfer Requests Buffer:");
            log.info("  Capacity: {}", config.ringBuffer().transferRequests().capacity());
            log.info("  Expected Batch Size: {}", config.ringBuffer().transferRequests().expectedBatchSize());
            log.info("  Max Idle Spins: {}", config.ringBuffer().transferRequests().maxIdleSpins());
            log.info("  Park Nanos: {}", config.ringBuffer().transferRequests().parkNanos());
        }

        if (config.accountsPartition() != null) {
            log.info("Account Partition:");
            log.info("  Hash Table Capacity: {}", config.accountsPartition().hashTableCapacity());
        }

        log.info("============================");
    }
}