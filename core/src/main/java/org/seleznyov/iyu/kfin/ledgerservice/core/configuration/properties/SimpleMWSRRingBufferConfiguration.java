package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record SimpleMWSRRingBufferConfiguration(
    long recordsCount,
    int writeAttempts,
    int writeSpinAttempts,
    int writeYieldAttempts
) {

}
