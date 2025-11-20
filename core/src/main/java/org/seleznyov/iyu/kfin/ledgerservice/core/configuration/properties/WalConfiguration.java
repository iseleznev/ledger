package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record WalConfiguration (
    String path,
    int writeFileBufferSize,
    int alignmentSize,
    long maxFileSizeMb,
    int maxIdleSpins,
    long parkNanos,
    String walFilePrefix,
    String checkpointFilePrefix,
    long bufferSizeMb,
    long batchEntriesCount,
    long minWalFlushIntervalMs,
    long maxWalFlushIntervalMs,
    int workerThreadsCount,
    long waitingEmptyRingBufferNanos,
    int emptyIterationsYieldRetries
) {

}
