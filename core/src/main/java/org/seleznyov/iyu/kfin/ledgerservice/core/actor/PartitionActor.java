package org.seleznyov.iyu.kfin.ledgerservice.core.actor;

import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.PartitionActorCommitConfirmRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.PartitionActorPartitionAmountRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor.PartitionActorTransferRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SimpleSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.utils.OrdinalUtils;

import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommitConfirmOffsetConstants.COMMIT_CONFIRM_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.PartitionAmountOffsetConstants.PARTITION_AMOUNT_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.TRANSFER_OPERATION_SIZE;

public class PartitionActor {

    private final LedgerConfiguration ledgerConfiguration;
    private final PartitionActorTransferRingBufferProcessor transferProcessor;
    private final PartitionActorCommitConfirmRingBufferProcessor commitProcessor;
    private final PartitionActorPartitionAmountRingBufferProcessor partitionAmountProcessor;
    private final SimpleSWSRRingBufferHandler transferOperationBuffer;
    private final MWSRRingBufferHandler commitConfirmRingBufferHandler;
    private final SimpleSWSRRingBufferHandler externalPartitionsAmountsRingBufferHandler;

    private int recordsCountQuota;
    private long processed;
    private PartitionActorState actorState;

    private long walSequenceId;

    public PartitionActor(
        LedgerConfiguration ledgerConfiguration,
        SimpleSWSRRingBufferHandler transferOperationBuffer,
        MWSRRingBufferHandler commitConfirmRingBufferHandler,
        SimpleSWSRRingBufferHandler externalPartitionsAmountsRingBufferHandler,
        PartitionActorTransferRingBufferProcessor transferProcessor,
        PartitionActorCommitConfirmRingBufferProcessor commitProcessor,
        PartitionActorPartitionAmountRingBufferProcessor partitionAmountProcessor
//        long walSequenceId
    ) {
        this.actorState = PartitionActorState.EXTERNAL_PARTITIONS_AMOUNTS_UPDATE;
        this.ledgerConfiguration = ledgerConfiguration;
        this.transferProcessor = transferProcessor;
        this.commitProcessor = commitProcessor;
        this.partitionAmountProcessor = partitionAmountProcessor;
        this.walSequenceId = OrdinalUtils.nextTimestampBasedOrdinal();
        this.transferOperationBuffer = transferOperationBuffer;
        this.commitConfirmRingBufferHandler = commitConfirmRingBufferHandler;
        this.externalPartitionsAmountsRingBufferHandler = externalPartitionsAmountsRingBufferHandler;
//        this.walSequenceId = walSequenceId;
    }

    public long processActor() {
        if (processed == 0 || recordsCountQuota == 0) {
            switch (actorState) {
                case PartitionActorState.TRANSFER_OPERATION -> {
                    actorState = PartitionActorState.COMMIT_CONFIRM;
                    recordsCountQuota = ledgerConfiguration.partitionActor().commitsCountQuota();
                }
                case PartitionActorState.COMMIT_CONFIRM -> {
                    actorState = PartitionActorState.EXTERNAL_PARTITIONS_AMOUNTS_UPDATE;
                    recordsCountQuota = ledgerConfiguration.partitionActor().partitionAmountsCountQuota();
                }
                case PartitionActorState.EXTERNAL_PARTITIONS_AMOUNTS_UPDATE -> {
                    actorState = PartitionActorState.TRANSFER_OPERATION;
                    recordsCountQuota = ledgerConfiguration.partitionActor().transfersCountQuota();
                }
                default -> throw new IllegalStateException("Unexpected value: " + actorState);
            }
        }
        if (actorState == PartitionActorState.TRANSFER_OPERATION) {
            processed = transferOperationBuffer.tryProcess(transferProcessor, TRANSFER_OPERATION_SIZE, TRANSFER_OPERATION_SIZE);
        }
        if (actorState == PartitionActorState.COMMIT_CONFIRM) {
            processed = commitConfirmRingBufferHandler.tryProcess(commitProcessor, COMMIT_CONFIRM_SIZE, COMMIT_CONFIRM_SIZE);
        }
        if (actorState == PartitionActorState.COMMIT_CONFIRM) {
            processed = externalPartitionsAmountsRingBufferHandler.tryProcess(partitionAmountProcessor, PARTITION_AMOUNT_SIZE, PARTITION_AMOUNT_SIZE);
        }
        recordsCountQuota--;

        return processed;
    }

    private UUID uuid(long msb, long lsb) {
        return new UUID(msb, lsb);
    }
}
