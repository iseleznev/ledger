package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record SimpleSWSRRingBufferConfiguration(
    long recordsCount,
    int writeAttempts,
    int writeSpinAttempts,
    int writeYieldAttempts
) {

}
