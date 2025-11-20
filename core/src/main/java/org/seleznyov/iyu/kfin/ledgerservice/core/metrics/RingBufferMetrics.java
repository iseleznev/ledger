package org.seleznyov.iyu.kfin.ledgerservice.core.metrics;

/**
 * Интерфейс для сбора метрик ring buffer'а.
 * Метрики используются для адаптивного управления размерами буферов и мониторинга производительности.
 */
public interface RingBufferMetrics {

    /**
     * Получить текущий процент заполненности буфера (0.0 - 1.0).
     * @return процент заполненности, где 1.0 означает полный буфер
     */
    double getUtilization();

    /**
     * Получить throughput (количество обработанных записей в секунду).
     * @return количество записей/сек
     */
    long getThroughput();

    /**
     * Получить среднюю latency обработки (в наносекундах).
     * @return средняя latency в наносекундах
     */
    long getAverageLatencyNanos();

    /**
     * Получить количество пропущенных записей (когда буфер был полон).
     * @return количество пропущенных записей
     */
    long getDroppedRecords();

    /**
     * Получить количество успешно обработанных записей с последнего сброса.
     * @return количество обработанных записей
     */
    long getProcessedRecords();

    /**
     * Получить текущий размер буфера в байтах.
     * @return размер буфера
     */
    long getBufferSize();

    /**
     * Получить количество ожидающих обработки записей.
     * @return количество записей в очереди
     */
    long getPendingRecords();

    /**
     * Получить среднее время простоя worker'а (в процентах от времени работы).
     * @return процент простоя (0.0 - 1.0)
     */
    double getIdleTimePercentage();

    /**
     * Сбросить счетчики метрик.
     */
    void reset();

    /**
     * Обновить метрики на основе текущего состояния.
     */
    void update();

    /**
     * Получить timestamp последнего обновления метрик.
     * @return timestamp в миллисекундах
     */
    long getLastUpdateTimestamp();

    /**
     * Получить текущий размер overflow queue (количество записей).
     * @return количество записей в overflow queue, 0 если overflow не используется
     */
    default long getOverflowQueueSize() {
        return 0;
    }

    /**
     * Получить общее количество записей, записанных в overflow queue.
     * @return общее количество записей
     */
    default long getTotalOverflowWrites() {
        return 0;
    }

    /**
     * Получить общее количество записей, перенесенных из overflow в primary buffer.
     * @return общее количество drained записей
     */
    default long getTotalDrainedFromOverflow() {
        return 0;
    }

    /**
     * Получить текущее состояние backpressure.
     * @return состояние backpressure, null если backpressure не используется
     */
    default org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureState getBackpressureState() {
        return null;
    }

    /**
     * Получить ratio записей в overflow к общему количеству записей.
     * @return overflow ratio (0.0 - 1.0)
     */
    default double getOverflowRatio() {
        long total = getProcessedRecords() + getDroppedRecords();
        if (total == 0) {
            return 0.0;
        }
        return (double) getDroppedRecords() / total;
    }
}