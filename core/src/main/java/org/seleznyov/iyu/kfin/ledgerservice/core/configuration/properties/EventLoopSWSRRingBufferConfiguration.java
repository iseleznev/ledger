package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record EventLoopSWSRRingBufferConfiguration(
    long recordsCount,
    int writeAttempts,
    int writeSpinAttempts,
    int writeYieldAttempts,
    int eventLoopMaxIdleSpins,
    int eventLoopParkNanos
) {

}
