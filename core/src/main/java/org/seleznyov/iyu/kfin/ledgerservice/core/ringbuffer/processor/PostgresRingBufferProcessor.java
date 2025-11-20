package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.constants.PostgresConstants;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriteWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.postgres.PostgresWriter;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

public class PostgresRingBufferProcessor implements RingBufferProcessor, PipelineRingBufferProcessor {

    private static final int BEFORE_BATCH_OPERATION_GAP = PostgresConstants.POSTGRES_HEADER_SIZE;

    private static final VarHandle PROCESS_OFFSET_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            PROCESS_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                PostgresRingBufferProcessor.class, "processOffset", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final LedgerConfiguration ledgerConfiguration;
    private final PostgresWriter postgresWriter;
    private final RingBufferProcessor walProcessor;
    private final PostgresWriteWorker[] writeWorkers;
    private final int recordSize;
    private long processOffset;
    private int writeSize;
    private long writeOffset;

    public PostgresRingBufferProcessor(
        LedgerConfiguration ledgerConfiguration,
        PostgresWriter postgresWriter,
        RingBufferProcessor walProcessor,
        PostgresWriteWorker[] writeWorkers,
        int recordSize
    ) {
        this.ledgerConfiguration = ledgerConfiguration;
        this.postgresWriter = postgresWriter;
        this.walProcessor = walProcessor;
        this.writeWorkers = writeWorkers;
        this.recordSize = recordSize;
    }

    public boolean tryProcessOffsetForward() {
        final long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
        boolean success = false;
        for (PostgresWriteWorker writeWorker : writeWorkers) {
            final long workerWriteOffset = writeWorker.writeOffset();
            if (currentProcessOffset == workerWriteOffset && !writeWorker.isWriting()) {
                final long workerWriteSize = writeWorker.writeSize();
                PROCESS_OFFSET_VAR_HANDLE.setRelease(this, currentProcessOffset + workerWriteSize);
                success = true;
            }
        }
        return success;
    }

    @Override
    public int beforeBatchProcessGap() {
        return BEFORE_BATCH_OPERATION_GAP;
    }

    @Override
    public long processOffset() {
        return (long) PROCESS_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    @Override
    public void processOffset(long processOffset) {
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, processOffset);
    }

    @Override
    public long process(
        MemorySegment processMemorySegment,
        RingBufferHandler targetRingBufferHandler,
        long processOffset,
        long stampOffset,
        int processSize,
        long walSequenceId,
        long stateSequenceId
    ) {
        final long sourceMemorySegmentSize = processMemorySegment.byteSize();
        long halfArenaSize = sourceMemorySegmentSize >> 1;
        int availableBeforeStampOffsetSize;
        long dependencyProcessOffset = walProcessor.processOffset();
        if (processOffset > stampOffset) {
            availableBeforeStampOffsetSize = processOffset < halfArenaSize
                ? (int) (halfArenaSize - processOffset)
                : (int) (sourceMemorySegmentSize - processOffset);
        } else if (stampOffset > processOffset) {
            availableBeforeStampOffsetSize = (int) (stampOffset - processOffset);
        } else {
            availableBeforeStampOffsetSize = 0;
        }

        int availableSize;

        if (processOffset > dependencyProcessOffset) {
            availableSize = processOffset < halfArenaSize
                ? (int) (halfArenaSize - processOffset)
                : (int) (sourceMemorySegmentSize - processOffset);
        } else if (dependencyProcessOffset > processOffset) {
            availableSize = (int) (dependencyProcessOffset - processOffset);
        } else {
            availableSize = 0;
        }

        if (availableSize > availableBeforeStampOffsetSize) {
            availableSize = availableBeforeStampOffsetSize;
        }

        if (availableSize < recordSize) {
            availableSize = 0;
        }

        if (availableSize <= 0) {
            return availableSize;
        }

        writeOffset = processOffset;

        for (PostgresWriteWorker writeWorker : writeWorkers) {
            writeSize = availableSize;
            if (writeSize > processSize) {
                writeSize = processSize;
            }
            if (!writeWorker.isWriting()) {
                writeWorker.writeSize(writeSize);
                writeWorker.writeOffset(writeOffset);
                availableSize -= writeSize;
                writeOffset += writeSize;
            }
            if (writeSize <= 0) {
                break;
            }
        }

        final long totalWritten = postgresWriter.write(
            processMemorySegment,
            processOffset,
            availableSize
        );

        long nextProcessOffset = processOffset + totalWritten;
        if (nextProcessOffset >= sourceMemorySegmentSize) {
            nextProcessOffset = 0;
        }

        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, nextProcessOffset);

        return totalWritten;
    }
}
