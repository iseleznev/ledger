package org.seleznyov.iyu.kfin.ledgerservice.core.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Менеджер для адаптивного управления размерами ring buffer'ов на основе метрик.
 * <p>
 * Алгоритм адаптации:
 * 1. HIGH UTILIZATION (>80%): увеличить размер буфера на 50%
 * 2. LOW UTILIZATION (<20%) и LOW THROUGHPUT: уменьшить размер буфера на 25%
 * 3. HIGH LATENCY (>threshold): увеличить размер буфера на 30%
 * 4. DROPPED RECORDS: увеличить размер буфера на 100%
 */
public class AdaptiveBufferManager {

    private static final Logger log = LoggerFactory.getLogger(AdaptiveBufferManager.class);

    // Thresholds for adaptation
    private static final double HIGH_UTILIZATION_THRESHOLD = 0.8;
    private static final double LOW_UTILIZATION_THRESHOLD = 0.2;
    private static final long HIGH_LATENCY_THRESHOLD_NANOS = 10_000_000L; // 10ms
    private static final long LOW_THROUGHPUT_THRESHOLD = 100; // records/sec

    // Scaling factors
    private static final double SCALE_UP_HIGH_UTIL = 1.5;
    private static final double SCALE_UP_HIGH_LATENCY = 1.3;
    private static final double SCALE_UP_DROPPED = 2.0;
    private static final double SCALE_DOWN = 0.75;

    // Limits
    private static final long MIN_BUFFER_SIZE = 64 * 1024; // 64KB
    private static final long MAX_BUFFER_SIZE = 256 * 1024 * 1024; // 256MB

    private final RingBufferMetricsCollector metricsCollector;
    private final ConcurrentHashMap<String, BufferConfig> bufferConfigs = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler;
    private final long adaptationIntervalMs;
    private volatile boolean running = false;
    private volatile boolean enableAdaptation = true;

    /**
     * Создает менеджер адаптивных буферов.
     *
     * @param metricsCollector коллектор метрик
     * @param adaptationIntervalMs интервал адаптации в миллисекундах
     */
    public AdaptiveBufferManager(
        RingBufferMetricsCollector metricsCollector,
        long adaptationIntervalMs
    ) {
        this.metricsCollector = metricsCollector;
        this.adaptationIntervalMs = adaptationIntervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "AdaptiveBuffer-Manager");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Регистрирует буфер для адаптивного управления.
     *
     * @param name имя буфера
     * @param initialSize начальный размер буфера
     * @param callback callback для применения нового размера
     */
    public void registerBuffer(String name, long initialSize, BufferResizeCallback callback) {
        bufferConfigs.put(name, new BufferConfig(initialSize, callback));
        log.debug("Registered buffer {} for adaptive management with initial size {}", name, initialSize);
    }

    /**
     * Удаляет буфер из управления.
     *
     * @param name имя буфера
     */
    public void unregisterBuffer(String name) {
        bufferConfigs.remove(name);
        log.debug("Unregistered buffer {} from adaptive management", name);
    }

    /**
     * Запускает адаптивное управление.
     */
    public void start() {
        if (running) {
            log.warn("Adaptive buffer manager already running");
            return;
        }

        running = true;
        scheduler.scheduleAtFixedRate(
            this::adaptBuffers,
            adaptationIntervalMs,
            adaptationIntervalMs,
            TimeUnit.MILLISECONDS
        );

        log.info("Started adaptive buffer manager with interval {}ms", adaptationIntervalMs);
    }

    /**
     * Останавливает адаптивное управление.
     */
    public void stop() {
        if (!running) {
            return;
        }

        running = false;
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }

        log.info("Stopped adaptive buffer manager");
    }

    /**
     * Включает/выключает адаптацию.
     *
     * @param enable true для включения, false для выключения
     */
    public void setAdaptationEnabled(boolean enable) {
        this.enableAdaptation = enable;
        log.info("Adaptation {}", enable ? "enabled" : "disabled");
    }

    /**
     * Адаптирует размеры всех зарегистрированных буферов.
     */
    private void adaptBuffers() {
        if (!enableAdaptation) {
            return;
        }

        try {
            for (var entry : bufferConfigs.entrySet()) {
                String bufferName = entry.getKey();
                BufferConfig config = entry.getValue();

                RingBufferMetrics metrics = metricsCollector.getMetrics(bufferName);
                if (metrics == null) {
                    continue;
                }

                try {
                    adaptBuffer(bufferName, config, metrics);
                } catch (Exception e) {
                    log.warn("Error adapting buffer {}", bufferName, e);
                }
            }
        } catch (Exception e) {
            log.error("Error in adaptation cycle", e);
        }
    }

    /**
     * Адаптирует размер конкретного буфера.
     */
    private void adaptBuffer(String name, BufferConfig config, RingBufferMetrics metrics) {
        long currentSize = config.currentSize;
        double utilization = metrics.getUtilization();
        long latency = metrics.getAverageLatencyNanos();
        long throughput = metrics.getThroughput();
        long dropped = metrics.getDroppedRecords();

        AdaptationReason reason = null;
        double scaleFactor = 1.0;

        // Priority 1: Handle dropped records (critical)
        if (dropped > config.lastDroppedRecords) {
            reason = AdaptationReason.DROPPED_RECORDS;
            scaleFactor = SCALE_UP_DROPPED;
        }
        // Priority 2: High utilization
        else if (utilization > HIGH_UTILIZATION_THRESHOLD) {
            reason = AdaptationReason.HIGH_UTILIZATION;
            scaleFactor = SCALE_UP_HIGH_UTIL;
        }
        // Priority 3: High latency
        else if (latency > HIGH_LATENCY_THRESHOLD_NANOS) {
            reason = AdaptationReason.HIGH_LATENCY;
            scaleFactor = SCALE_UP_HIGH_LATENCY;
        }
        // Priority 4: Low utilization with low throughput (can scale down)
        else if (utilization < LOW_UTILIZATION_THRESHOLD && throughput < LOW_THROUGHPUT_THRESHOLD) {
            reason = AdaptationReason.LOW_UTILIZATION;
            scaleFactor = SCALE_DOWN;
        }

        // Apply adaptation if needed
        if (reason != null && scaleFactor != 1.0) {
            long newSize = (long) (currentSize * scaleFactor);
            newSize = Math.max(MIN_BUFFER_SIZE, Math.min(MAX_BUFFER_SIZE, newSize));

            if (newSize != currentSize) {
                log.info("Adapting buffer {}: {} -> {} bytes (reason: {}, utilization: {:.2f}%, latency: {}μs, throughput: {}/s, dropped: {})",
                    name,
                    currentSize,
                    newSize,
                    reason,
                    utilization * 100,
                    latency / 1000,
                    throughput,
                    dropped
                );

                // Apply new size through callback
                if (config.resizeCallback != null) {
                    try {
                        config.resizeCallback.onResize(name, currentSize, newSize);
                        config.currentSize = newSize;
                    } catch (Exception e) {
                        log.error("Failed to resize buffer {}", name, e);
                    }
                }
            }
        }

        // Update last state
        config.lastDroppedRecords = dropped;
    }

    /**
     * Получить текущую конфигурацию буфера.
     *
     * @param name имя буфера
     * @return конфигурация или null
     */
    public BufferConfig getBufferConfig(String name) {
        return bufferConfigs.get(name);
    }

    /**
     * Получить текущий размер буфера.
     *
     * @param name имя буфера
     * @return размер в байтах или -1 если не найден
     */
    public long getCurrentBufferSize(String name) {
        BufferConfig config = bufferConfigs.get(name);
        return config != null ? config.currentSize : -1;
    }

    public boolean isRunning() {
        return running;
    }

    /**
     * Callback для применения нового размера буфера.
     */
    @FunctionalInterface
    public interface BufferResizeCallback {
        /**
         * Вызывается при изменении размера буфера.
         *
         * @param bufferName имя буфера
         * @param oldSize старый размер
         * @param newSize новый размер
         */
        void onResize(String bufferName, long oldSize, long newSize);
    }

    /**
     * Конфигурация буфера.
     */
    public static class BufferConfig {
        private long currentSize;
        private long lastDroppedRecords;
        private final BufferResizeCallback resizeCallback;

        public BufferConfig(long initialSize, BufferResizeCallback resizeCallback) {
            this.currentSize = initialSize;
            this.lastDroppedRecords = 0;
            this.resizeCallback = resizeCallback;
        }

        public long getCurrentSize() {
            return currentSize;
        }

        public long getLastDroppedRecords() {
            return lastDroppedRecords;
        }
    }

    /**
     * Причины адаптации размера буфера.
     */
    public enum AdaptationReason {
        HIGH_UTILIZATION,
        LOW_UTILIZATION,
        HIGH_LATENCY,
        DROPPED_RECORDS
    }
}
