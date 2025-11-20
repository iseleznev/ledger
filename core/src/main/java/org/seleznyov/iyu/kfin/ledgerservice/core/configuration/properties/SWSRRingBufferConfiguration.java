package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record SWSRRingBufferConfiguration(
    long recordsCount,
    int writeAttempts,
    int writeSpinAttempts,
    int writeYieldAttempts
) {

}
