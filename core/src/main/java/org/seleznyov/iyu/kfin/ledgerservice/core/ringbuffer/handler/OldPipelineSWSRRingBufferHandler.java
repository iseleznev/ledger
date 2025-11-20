package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;

public class OldPipelineSWSRRingBufferHandler implements RingBufferHandler {

    private static final VarHandle WRITE_OFFSET_VAR_HANDLE;
    private static final VarHandle WAL_SEQUENCE_ID_VAR_HANDLE;
    private static final VarHandle HASH_TABLE_ORDINAL_VAR_HANDLE;
    private static final VarHandle SNAPSHOT_ID_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            WRITE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                OldPipelineSWSRRingBufferHandler.class, "stampOffset", long.class);
            WAL_SEQUENCE_ID_VAR_HANDLE = lookup.findVarHandle(
                OldPipelineSWSRRingBufferHandler.class, "walSequenceId", long.class);
            HASH_TABLE_ORDINAL_VAR_HANDLE = lookup.findVarHandle(
                OldPipelineSWSRRingBufferHandler.class, "hashTableOrdinal", long.class);
            SNAPSHOT_ID_VAR_HANDLE = lookup.findVarHandle(
                OldPipelineSWSRRingBufferHandler.class, "snapshotId", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final MemorySegment memorySegment;
    private final long bufferSize;
    private final long halfBufferSize;
    private final RingBufferProcessor firstPipelineProcessor;
    private final boolean walSequenceIdNeeded;
    private final boolean snapshotIdNeeded;

    private long stampOffset;
    private long walSequenceId;
    private long hashTableOrdinal;
    private long processOffset;
    private long snapshotId;

    public OldPipelineSWSRRingBufferHandler(
        MemorySegment memorySegment,
        RingBufferProcessor firstPipelineProcessor,
        boolean walSequenceIdNeeded,
        boolean snapshotIdNeeded
    ) {
        this.firstPipelineProcessor = firstPipelineProcessor;
        this.memorySegment = memorySegment;
        this.bufferSize = memorySegment.byteSize();
        this.halfBufferSize = this.bufferSize >> 1;
        this.stampOffset = 0;
        this.hashTableOrdinal = 0;
        this.walSequenceId = 0;
        this.walSequenceIdNeeded = walSequenceIdNeeded;
        this.snapshotIdNeeded = snapshotIdNeeded;
    }

    /**
     * Single writer - fence'ы достаточно, CAS не нужен
     */


    public boolean tryStampForward(RingBufferStamper ringBufferStamper, long walSequenceId, long hashTableOrdinal, int maxAttempts) {
        long recordSize = ringBufferStamper.stampRecordSize();

        for (int attempt = 0; attempt < maxAttempts; attempt++) {

            long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
            long nextStampOffset = (stampOffset + recordSize) % bufferSize;
            long currentPipelineProcessOffset = firstPipelineProcessor.processOffset();

            long availableSize;
            if (currentStampOffset > currentPipelineProcessOffset) {
                availableSize = currentStampOffset < this.halfBufferSize
                    ? this.halfBufferSize - currentStampOffset
                    : this.bufferSize - currentStampOffset;
            } else if (currentPipelineProcessOffset > currentStampOffset) {
                availableSize = currentPipelineProcessOffset - currentStampOffset;
            } else {
                availableSize = 0;
            }
            if (availableSize > recordSize) {
                availableSize = recordSize;
            }

            if (availableSize < recordSize) {
                if (attempt < 20) {
                    Thread.onSpinWait();
                } else if (attempt < 50) {
                    Thread.yield();
                } else {
                    LockSupport.parkNanos(1_000L << Math.min(attempt - 50, 10));
                }
                continue;
            }

            ringBufferStamper.stamp(memorySegment, currentPipelineProcessOffset, availableSize, walSequenceId, hashTableOrdinal);

            if (currentPipelineProcessOffset >= this.halfBufferSize && nextStampOffset <= this.halfBufferSize && availableSize > 0) {
                final long bufferStartSequenceId = (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this);
                final long bufferStartEntriesAhead = nextStampOffset / POSTGRES_ENTRY_RECORD_SIZE;
                if (bufferStartSequenceId < bufferStartEntriesAhead) {
                    throw new IllegalStateException("Buffer start wal sequence id is less than entries count in the buffer for buffer start sequence id = " + bufferStartSequenceId + ", entries count ahead = " + bufferStartEntriesAhead);
                }
                WAL_SEQUENCE_ID_VAR_HANDLE.set(this, walSequenceId - bufferStartEntriesAhead);
            }

            HASH_TABLE_ORDINAL_VAR_HANDLE.set(this, hashTableOrdinal);
            WRITE_OFFSET_VAR_HANDLE.setRelease(this, nextStampOffset);

            return true;
        }

        return false;
    }

    @Override
    public long tryProcess(RingBufferProcessor processor, RingBufferHandler targetRingBuffer, int expectedSize, int recordSize) {
        final long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
        final long currentProcessOffset = processor.processOffset();
        final long stateSequenceId = (long) HASH_TABLE_ORDINAL_VAR_HANDLE.get(this);
        final long walSequenceId = (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this);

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

        return processor.process(memorySegment, null, currentProcessOffset, stampOffset, (int) availableSize, walSequenceId, stateSequenceId);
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