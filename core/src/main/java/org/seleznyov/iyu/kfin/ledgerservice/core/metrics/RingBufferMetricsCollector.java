package org.seleznyov.iyu.kfin.ledgerservice.core.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Коллектор метрик для всех ring buffer'ов в системе.
 * Периодически обновляет и агрегирует метрики.
 */
public class RingBufferMetricsCollector {

    private static final Logger log = LoggerFactory.getLogger(RingBufferMetricsCollector.class);

    private static final VarHandle RUNNING_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            RUNNING_VAR_HANDLE = lookup.findVarHandle(
                RingBufferMetricsCollector.class, "running", boolean.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final Map<String, RingBufferMetrics> metricsMap = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler;
    private final long updateIntervalMs;
    private boolean running;

    /**
     * Создает коллектор метрик.
     *
     * @param updateIntervalMs интервал обновления метрик в миллисекундах
     */
    public RingBufferMetricsCollector(long updateIntervalMs) {
        this.updateIntervalMs = updateIntervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "RingBufferMetrics-Collector");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Регистрирует ring buffer для сбора метрик.
     *
     * @param name имя буфера
     * @param metrics метрики буфера
     */
    public void register(String name, RingBufferMetrics metrics) {
        metricsMap.put(name, metrics);
        log.debug("Registered metrics for ring buffer: {}", name);
    }

    /**
     * Удаляет метрики буфера.
     *
     * @param name имя буфера
     */
    public void unregister(String name) {
        metricsMap.remove(name);
        log.debug("Unregistered metrics for ring buffer: {}", name);
    }

    /**
     * Получить метрики конкретного буфера.
     *
     * @param name имя буфера
     * @return метрики или null, если буфер не зарегистрирован
     */
    public RingBufferMetrics getMetrics(String name) {
        return metricsMap.get(name);
    }

    /**
     * Получить все зарегистрированные метрики.
     *
     * @return карта имя -> метрики
     */
    public Map<String, RingBufferMetrics> getAllMetrics() {
        return Map.copyOf(metricsMap);
    }

    /**
     * Запускает периодический сбор метрик.
     */
    public void start() {
        if ((boolean) RUNNING_VAR_HANDLE.getAcquire(this)) {
            log.warn("Metrics collector already running");
            return;
        }

        RUNNING_VAR_HANDLE.setRelease(this, true);
        scheduler.scheduleAtFixedRate(
            this::collectMetrics,
            updateIntervalMs,
            updateIntervalMs,
            TimeUnit.MILLISECONDS
        );

        log.info("Started metrics collector with update interval {}ms", updateIntervalMs);
    }

    /**
     * Останавливает сбор метрик.
     */
    public void stop() {
        if (!(boolean) RUNNING_VAR_HANDLE.getAcquire(this)) {
            return;
        }

        RUNNING_VAR_HANDLE.setRelease(this, false);
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }

        log.info("Stopped metrics collector");
    }

    /**
     * Собирает метрики со всех зарегистрированных буферов.
     */
    private void collectMetrics() {
        try {
            for (Map.Entry<String, RingBufferMetrics> entry : metricsMap.entrySet()) {
                try {
                    entry.getValue().update();
                } catch (Exception e) {
                    log.warn("Error updating metrics for buffer {}", entry.getKey(), e);
                }
            }
        } catch (Exception e) {
            log.error("Error in metrics collection cycle", e);
        }
    }

    /**
     * Получить агрегированную статистику по всем буферам.
     *
     * @return агрегированная статистика
     */
    public AggregatedMetrics getAggregatedMetrics() {
        double totalUtilization = 0;
        long totalThroughput = 0;
        long totalProcessed = 0;
        long totalDropped = 0;
        long maxLatency = 0;
        int count = 0;

        for (RingBufferMetrics metrics : metricsMap.values()) {
            totalUtilization += metrics.getUtilization();
            totalThroughput += metrics.getThroughput();
            totalProcessed += metrics.getProcessedRecords();
            totalDropped += metrics.getDroppedRecords();
            maxLatency = Math.max(maxLatency, metrics.getAverageLatencyNanos());
            count++;
        }

        return new AggregatedMetrics(
            count > 0 ? totalUtilization / count : 0.0,
            totalThroughput,
            totalProcessed,
            totalDropped,
            maxLatency,
            count
        );
    }

    /**
     * Сбрасывает все метрики.
     */
    public void resetAll() {
        for (RingBufferMetrics metrics : metricsMap.values()) {
            metrics.reset();
        }
        log.info("Reset all metrics");
    }

    /**
     * Логирует текущие метрики всех буферов.
     */
    public void logMetrics() {
        if (!log.isInfoEnabled()) {
            return;
        }

        log.info("=== Ring Buffer Metrics ===");
        for (Map.Entry<String, RingBufferMetrics> entry : metricsMap.entrySet()) {
            RingBufferMetrics m = entry.getValue();
            log.info("{}: utilization={:.2f}%, throughput={}/s, latency={}μs, processed={}, dropped={}, pending={}",
                entry.getKey(),
                m.getUtilization() * 100,
                m.getThroughput(),
                m.getAverageLatencyNanos() / 1000,
                m.getProcessedRecords(),
                m.getDroppedRecords(),
                m.getPendingRecords()
            );
        }

        AggregatedMetrics agg = getAggregatedMetrics();
        log.info("AGGREGATED: avg_utilization={:.2f}%, total_throughput={}/s, total_processed={}, total_dropped={}, max_latency={}μs, buffers={}",
            agg.averageUtilization * 100,
            agg.totalThroughput,
            agg.totalProcessedRecords,
            agg.totalDroppedRecords,
            agg.maxLatencyNanos / 1000,
            agg.bufferCount
        );
    }

    public boolean isRunning() {
        return (boolean) RUNNING_VAR_HANDLE.getAcquire(this);
    }

    /**
     * Агрегированные метрики по всем буферам.
     */
    public record AggregatedMetrics(
        double averageUtilization,
        long totalThroughput,
        long totalProcessedRecords,
        long totalDroppedRecords,
        long maxLatencyNanos,
        int bufferCount
    ) {
    }
}
