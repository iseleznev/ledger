package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record RingBufferConfiguration(
    SWSRRingBufferConfiguration commitsConfirmations,
    EventLoopMWSRRingBufferConfiguration transferRequests,
    SWSRRingBufferConfiguration actorTransferOperations,
    SWSRRingBufferConfiguration entries,
    SWSRRingBufferConfiguration snapshots,
    SWSRRingBufferConfiguration externalPartitionsAmounts,
    PipelineSWSRRingBufferConfiguration walProcessing,
    PipelineSWSRRingBufferConfiguration snapshotProcessing,
    EventLoopSWSRRingBufferConfiguration wal
) {

}
