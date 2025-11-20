package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;

public class MWSRRingBufferHandler implements RingBufferHandler {

    private static final VarHandle WRITE_OFFSET_VAR_HANDLE;
    private static final VarHandle PROCESS_OFFSET_VAR_HANDLE;
    private static final VarHandle WAL_SEQUENCE_ID_VAR_HANDLE;
    private static final VarHandle SNAPSHOT_ID_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            WRITE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                MWSRRingBufferHandler.class, "stampOffset", long.class);
            PROCESS_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                MWSRRingBufferHandler.class, "processOffset", long.class);
            WAL_SEQUENCE_ID_VAR_HANDLE = lookup.findVarHandle(
                MWSRRingBufferHandler.class, "walSequenceId", long.class);
            SNAPSHOT_ID_VAR_HANDLE = lookup.findVarHandle(
                MWSRRingBufferHandler.class, "snapshotId", long.class);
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
    private final boolean walSequenceIdNeeded;
    private final boolean snapshotIdNeeded;

    private long stampOffset = 0;
    private long processOffset = 0;
    private long walSequenceId;
    private long snapshotId;
    private long previousProcessedSize = 0;

    public MWSRRingBufferHandler(Arena arena, long bufferSize, boolean walSequenceIdNeeded, boolean snapshotIdNeeded) {
        this.arena = arena;
        this.memorySegment = arena.allocate(bufferSize, CPU_CACHE_LINE_SIZE);
        this.walSequenceIdNeeded = walSequenceIdNeeded;
        this.snapshotIdNeeded = snapshotIdNeeded;
        this.bufferSize = bufferSize;
        this.halfBufferSize = bufferSize >> 1;
    }

    public MemorySegment memorySegment() {
        return this.memorySegment;
    }

    @Override
    public long tryProcess(RingBufferProcessor processor, RingBufferHandler targetRingBuffer, int expectedSize, int recordSize) {
        final long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
        final long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);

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

        if (availableSize <= 0) {
            return availableSize;
        }

        final long processedSize = processor.process(
            this.memorySegment,
            targetRingBuffer,
            currentProcessOffset,
            -1,
            (int) availableSize,
            walSequenceId,
            snapshotId
        );

        final long nextProcessOffset = (currentProcessOffset + processedSize) % bufferSize;
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, nextProcessOffset);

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

    public long processOffset() {
        return (long) PROCESS_OFFSET_VAR_HANDLE.getAcquire(this);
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
        return (long) PROCESS_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    @Override
    public long getProcessOffset() {
        return (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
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
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, processOffset);
    }

    @Override
    public void setProcessOffset(long processOffset) {
        PROCESS_OFFSET_VAR_HANDLE.set(this, processOffset);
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