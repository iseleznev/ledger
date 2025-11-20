package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;

public class PipelineSWSRRingBufferHandler implements RingBufferHandler {

    private static final VarHandle WRITE_OFFSET_VAR_HANDLE;
    private static final VarHandle WAL_SEQUENCE_ID_VAR_HANDLE;
    private static final VarHandle HASH_TABLE_ORDINAL_VAR_HANDLE;
    private static final VarHandle SNAPSHOT_ID_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            WRITE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                PipelineSWSRRingBufferHandler.class, "stampOffset", long.class);
            WAL_SEQUENCE_ID_VAR_HANDLE = lookup.findVarHandle(
                PipelineSWSRRingBufferHandler.class, "walSequenceId", long.class);
            HASH_TABLE_ORDINAL_VAR_HANDLE = lookup.findVarHandle(
                PipelineSWSRRingBufferHandler.class, "hashTableOrdinal", long.class);
            SNAPSHOT_ID_VAR_HANDLE = lookup.findVarHandle(
                PipelineSWSRRingBufferHandler.class, "snapshotId", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private Arena arena;
    private Arena resizeArena;
    private MemorySegment memorySegment;
    private MemorySegment resizeMemorySegment;
    private long bufferSize;
    private long halfBufferSize;
    private final RingBufferProcessor firstPipelineProcessor;
    private final boolean walSequenceIdNeeded;
    private final boolean snapshotIdNeeded;

    private long stampOffset;
    private long walSequenceId;
    private long hashTableOrdinal;
    private long processOffset;
    private long snapshotId;
    private long previousProcessedSize = 0;

    public PipelineSWSRRingBufferHandler(
        Arena arena,
        long bufferSize,
        RingBufferProcessor firstPipelineProcessor,
        boolean walSequenceIdNeeded,
        boolean snapshotIdNeeded
    ) {
        this.firstPipelineProcessor = firstPipelineProcessor;
        this.arena = arena;
        this.memorySegment = arena.allocate(bufferSize, CPU_CACHE_LINE_SIZE);
        this.bufferSize = bufferSize;
        this.halfBufferSize = this.bufferSize >> 1;
        this.stampOffset = 0;
        this.hashTableOrdinal = 0;
        this.walSequenceId = 0;
        this.walSequenceIdNeeded = walSequenceIdNeeded;
        this.snapshotIdNeeded = snapshotIdNeeded;
    }

    @Override
    public long tryProcess(RingBufferProcessor processor, RingBufferHandler targetRingBuffer, int expectedSize, int recordSize) {
        final long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
        final long currentProcessOffset = processor.processOffset();
        final long stateSequenceId = (long) HASH_TABLE_ORDINAL_VAR_HANDLE.get(this);
        final long walSequenceId = (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this);

        if (previousProcessedSize > 0
            && (currentProcessOffset < previousProcessedSize)
            && resizeMemorySegment != null
        ) {
            arena.close();
            arena = resizeArena;
            memorySegment = resizeMemorySegment;
            resizeMemorySegment = null;
            resizeArena = null;
        }

        long availableSize;
        if (currentProcessOffset > currentStampOffset) {
            availableSize = currentProcessOffset < this.halfBufferSize
                ? this.halfBufferSize - currentProcessOffset
                : this.bufferSize - currentProcessOffset;
        } else if (currentStampOffset > currentProcessOffset) {
            availableSize = currentStampOffset - currentProcessOffset;
        } else {
            availableSize = 0;
        }
        if (availableSize < recordSize) {
            availableSize = 0;
        }
        if (availableSize > expectedSize) {
            availableSize = expectedSize;
        }

        if (availableSize > expectedSize) {
            availableSize = expectedSize;
        }

        if (availableSize <= 0) {
            return availableSize;
        }

        final long processedSize = processor.process(memorySegment, null, currentProcessOffset, stampOffset, (int) availableSize, walSequenceId, stateSequenceId);

        previousProcessedSize = processedSize;

        return processedSize;
    }

    @Override
    public void resizeBuffer(Arena newArena, long newBufferSize) {
        if (resizeMemorySegment != null) {
            throw new IllegalStateException("Buffer is already in resizing");
        }
        this.resizeArena = newArena;
        this.resizeMemorySegment = resizeArena.allocate(newBufferSize, CPU_CACHE_LINE_SIZE);
        this.bufferSize = newBufferSize;
        this.halfBufferSize = newBufferSize >> 1;
    }

    public long walSequenceId() {
        return (long) WAL_SEQUENCE_ID_VAR_HANDLE.getAcquire(this);
    }

    public long stateSequenceId() {
        return (long) HASH_TABLE_ORDINAL_VAR_HANDLE.getAcquire(this);
    }

    public long stampOffset() {
        return (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    public long readyToProcess(
        long currentProcessOffset,
        long dependencyProcessOffset,
        int expectedSize,
        int recordSize
    ) {
        final long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);

        long stampAvailableSize;
        if (currentProcessOffset > currentStampOffset) {
            stampAvailableSize = currentProcessOffset < this.halfBufferSize
                ? this.halfBufferSize - currentProcessOffset
                : this.bufferSize - currentProcessOffset;
        } else if (currentStampOffset > currentProcessOffset) {
            stampAvailableSize = currentStampOffset - currentProcessOffset;
        } else {
            stampAvailableSize = 0;
        }
        if (stampAvailableSize < recordSize) {
            stampAvailableSize = 0;
        }
        if (stampAvailableSize > expectedSize) {
            stampAvailableSize = expectedSize;
        }

        long availableSize;
        if (currentProcessOffset > dependencyProcessOffset) {
            availableSize = currentProcessOffset < this.halfBufferSize
                ? this.halfBufferSize - currentProcessOffset
                : this.bufferSize - currentProcessOffset;
        } else if (currentStampOffset > currentProcessOffset) {
            availableSize = dependencyProcessOffset - currentProcessOffset;
        } else {
            availableSize = 0;
        }
        if (availableSize < recordSize) {
            availableSize = 0;
        }
        if (availableSize > expectedSize) {
            availableSize = expectedSize;
        }

        if (availableSize > stampAvailableSize) {
            availableSize = stampAvailableSize;
        }

        if (availableSize <= 0) {
            return availableSize;
        }
        return availableSize;
    }

    public MemorySegment memorySegment() {
        return memorySegment;
    }

    @Override
    public long acquireWriteOffset() {
        return (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    @Override
    public long getWriteOffset() {
        return (long) WRITE_OFFSET_VAR_HANDLE.get(this);
    }

    @Override
    public long acquireProcessOffset() {
        return firstPipelineProcessor.processOffset();
    }

    @Override
    public long getProcessOffset() {
        return firstPipelineProcessor.processOffset();
    }

    @Override
    public long getBufferSize() {
        return bufferSize;
    }

    @Override
    public void releaseWriteOffset(long writeOffset) {
        WRITE_OFFSET_VAR_HANDLE.setRelease(this, writeOffset);
    }

    @Override
    public void setWriteOffset(long writeOffset) {
        WRITE_OFFSET_VAR_HANDLE.set(this, writeOffset);
    }

    @Override
    public void releaseProcessOffset(long processOffset) {
        firstPipelineProcessor.processOffset(processOffset);
    }

    @Override
    public void setProcessOffset(long processOffset) {
        firstPipelineProcessor.processOffset(processOffset);
    }

    @Override
    public boolean compareAndSetWriteOffset(long expectedWriteOffset, long newWriteOffset) {
        return WRITE_OFFSET_VAR_HANDLE.compareAndSet(this, expectedWriteOffset, newWriteOffset);
    }

    @Override
    public boolean walSequenceIdNeeded() {
        return walSequenceIdNeeded;
    }

    @Override
    public boolean snapshotIdNeeded() {
        return snapshotIdNeeded;
    }

    @Override
    public long getWalSequenceId() {
        return (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this);
    }

    @Override
    public void setWalSequenceId(long walSequenceId) {
        WAL_SEQUENCE_ID_VAR_HANDLE.set(this, walSequenceId);
    }

    @Override
    public long getSnapshotId() {
        return (long) SNAPSHOT_ID_VAR_HANDLE.get(this);
    }

    @Override
    public void setSnapshotId(long snapshotId) {
        SNAPSHOT_ID_VAR_HANDLE.set(this, snapshotId);
    }
}