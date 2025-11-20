package org.seleznyov.iyu.kfin.ledgerservice.core.partition.bootstrap;

import org.seleznyov.iyu.kfin.ledgerservice.core.actor.PartitionActor;
import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.PartitionActorCommitConfirmRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.PartitionActorPartitionAmountRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.PartitionActorTransferRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;

public class PartitionActorHolder {

    private LedgerConfiguration ledgerConfiguration;
    private PartitionActor partitionActor;
    private SimpleSWSRRingBufferHandler transferOperationActorRingBufferHandler;
    private MWSRRingBufferHandler commitConfirmRingBufferHandler;
    private SimpleSWSRRingBufferHandler externalPartitionAmountRingBufferHandler;
    private PartitionActorTransferRingBufferProcessor transferRingBufferProcessor;
    private PartitionActorCommitConfirmRingBufferProcessor commitConfirmRingBufferProcessor;
    private PartitionActorPartitionAmountRingBufferProcessor partitionAmountRingBufferProcessor;
    private int partitionNumber;

    public PartitionActorHolder(LedgerConfiguration ledgerConfiguration) {
        this.ledgerConfiguration = ledgerConfiguration;
    }

    public void buildPartitionActor(
        SimpleSWSRRingBufferHandler transferOperationActorRingBufferHandler,
        MWSRRingBufferHandler commitConfirmRingBufferHandler,
        SimpleSWSRRingBufferHandler externalPartitionAmountRingBufferHandler,
        PartitionActorTransferRingBufferProcessor transferRingBufferProcessor,
        PartitionActorCommitConfirmRingBufferProcessor commitConfirmRingBufferProcessor,
        PartitionActorPartitionAmountRingBufferProcessor partitionAmountRingBufferProcessor
    ) {
        this.transferOperationActorRingBufferHandler = transferOperationActorRingBufferHandler;
        this.commitConfirmRingBufferHandler = commitConfirmRingBufferHandler;
        this.externalPartitionAmountRingBufferHandler = externalPartitionAmountRingBufferHandler;
        this.transferRingBufferProcessor = transferRingBufferProcessor;
        this.commitConfirmRingBufferProcessor = commitConfirmRingBufferProcessor;
        this.partitionAmountRingBufferProcessor = partitionAmountRingBufferProcessor;
        this.partitionActor = new PartitionActor(
            ledgerConfiguration,
            transferOperationActorRingBufferHandler,
            commitConfirmRingBufferHandler,
            externalPartitionAmountRingBufferHandler,
            transferRingBufferProcessor,
            commitConfirmRingBufferProcessor,
            partitionAmountRingBufferProcessor
        );
    }
}
