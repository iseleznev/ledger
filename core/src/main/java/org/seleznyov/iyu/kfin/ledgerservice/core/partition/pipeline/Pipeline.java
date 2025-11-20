package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

public interface Pipeline {

    void initialize();

    void start();

    void stop();
}
