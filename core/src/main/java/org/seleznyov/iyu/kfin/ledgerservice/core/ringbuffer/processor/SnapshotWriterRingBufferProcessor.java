package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.snapshot.SnapshotWriter;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.SnapshotOffsetConstants.POSTGRES_SNAPSHOT_SIZE;

public class SnapshotWriterRingBufferProcessor implements PipelineRingBufferProcessor {

    private static final VarHandle PROCESS_OFFSET_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            PROCESS_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                SnapshotWriterRingBufferProcessor.class, "processOffset", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final LedgerConfiguration ledgerConfiguration;
    private final SnapshotWriter snapshotWriter;
    private long processOffset;

    public SnapshotWriterRingBufferProcessor(
        LedgerConfiguration ledgerConfiguration,
        SnapshotWriter snapshotWriter
    ) {
        this.ledgerConfiguration = ledgerConfiguration;
        this.snapshotWriter = snapshotWriter;
    }

    @Override
    public long pipelineProcessOffset() {
        return (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
    }

    @Override
    public int beforeBatchOperationGap() {
        return 0;
    }

    @Override
    public long process(
        MemorySegment memorySegment,
        long arenaSize,
        long stampOffset,
        int processSize,
        long snapshotWalSequenceId,
        long stateSequenceId
    ) {
        long halfArenaSize = arenaSize >> 1;
        long availableSize;
        long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
        if (currentProcessOffset > stampOffset) {
            availableSize = currentProcessOffset < halfArenaSize
                ? halfArenaSize - currentProcessOffset
                : arenaSize - currentProcessOffset;
        } else if (stampOffset > currentProcessOffset) {
            availableSize = stampOffset - currentProcessOffset;
        } else {
            availableSize = 0;
        }
        if (availableSize < processSize) {
            availableSize = 0;
        }
        if (availableSize > processSize) {
            availableSize = processSize;
        }

        if (availableSize > ledgerConfiguration.snapshot().batchEntriesCount() * POSTGRES_SNAPSHOT_SIZE) {
            availableSize = ledgerConfiguration.snapshot().batchEntriesCount() * POSTGRES_SNAPSHOT_SIZE;
        }

        if (availableSize <= 0) {
            return availableSize;
        }

        final long actualSnapshotWalSequenceId = snapshotWalSequenceId + (currentProcessOffset / POSTGRES_SNAPSHOT_SIZE);

        final long totalWritten = snapshotWriter.write(
            memorySegment,
            availableSize,
            actualSnapshotWalSequenceId,
            currentProcessOffset
        );

        currentProcessOffset += totalWritten;
        if (currentProcessOffset >= arenaSize) {
            currentProcessOffset = 0;
        }
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, currentProcessOffset);

        return totalWritten;
    }
}
