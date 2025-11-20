package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record LedgerEntriesConfiguration(
    int threadsStripeSize,
    int batchEntriesCount,
    boolean halfBatchBarrier,
    int entryRecordsCountToSnapshot,
    int millisToSnapshot,
    int workerBoundedQueueSize,
    int maxIdleSpins,
    long parkNanos,
    // Metrics collection configuration
    int metricsCollectionIterations,  // Собирать метрики каждые N итераций (0 = отключить)
    long metricsCollectionIntervalNanos  // Минимальный интервал между сбором метрик в наносекундах
) {

}
