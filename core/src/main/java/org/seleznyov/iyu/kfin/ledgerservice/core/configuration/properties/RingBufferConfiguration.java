package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record RingBufferConfiguration(
    SimpleSWSRRingBufferConfiguration commitsConfirmations,
    EventLoopMWSRRingBufferConfiguration transferRequests,
    SimpleSWSRRingBufferConfiguration actorTransferOperations,
    SimpleSWSRRingBufferConfiguration entryRecords,
    SimpleSWSRRingBufferConfiguration snapshots,
    SimpleSWSRRingBufferConfiguration externalPartitionsAmounts,
    PipelineSWSRRingBufferConfiguration walProcessing,
    PipelineSWSRRingBufferConfiguration snapshotProcessing,
    EventLoopSWSRRingBufferConfiguration wal
) {

}
