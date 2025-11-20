package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.snapshot.SnapshotWriter;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.SnapshotOffsetConstants.POSTGRES_SNAPSHOT_SIZE;

public class SnapshotWriterRingBufferProcessor implements RingBufferProcessor {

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
    public long processOffset() {
        return (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
    }

    @Override
    public void processOffset(long processOffset) {
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, processOffset);
    }

    @Override
    public int beforeBatchProcessGap() {
        return 0;
    }

    @Override
    public long process(
        MemorySegment processMemorySegment,
        RingBufferHandler targetRingBufferHandler,
        long processOffset,
        long stampOffset,
        int processSize,
        long walSequenceId,
        long snapshotId
    ) {
        final long bufferSize = targetRingBufferHandler.getBufferSize();
        long halfBufferSize = bufferSize >> 1;

        long availableSize;
        long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
        if (currentProcessOffset > stampOffset) {
            availableSize = currentProcessOffset < halfBufferSize
                ? halfBufferSize - currentProcessOffset
                : bufferSize - currentProcessOffset;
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

        if (availableSize > ledgerConfiguration.snapshot().batchRecordsCount() * POSTGRES_SNAPSHOT_SIZE) {
            availableSize = ledgerConfiguration.snapshot().batchRecordsCount() * POSTGRES_SNAPSHOT_SIZE;
        }

        if (availableSize <= 0) {
            return availableSize;
        }

        final long actualSnapshotWalSequenceId = snapshotId + (currentProcessOffset / POSTGRES_SNAPSHOT_SIZE);

        final long totalWritten = snapshotWriter.write(
            processMemorySegment,
            availableSize,
            actualSnapshotWalSequenceId,
            currentProcessOffset
        );

        currentProcessOffset += totalWritten;
        if (currentProcessOffset >= bufferSize) {
            currentProcessOffset = 0;
        }
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, currentProcessOffset);

        return totalWritten;
    }
}
