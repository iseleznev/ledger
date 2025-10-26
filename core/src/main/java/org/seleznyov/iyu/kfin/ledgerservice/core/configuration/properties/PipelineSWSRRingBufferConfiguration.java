package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record PipelineSWSRRingBufferConfiguration(
    long recordsCount,
    int writeAttempts,
    int writeSpinAttempts,
    int writeYieldAttempts
) {

}
