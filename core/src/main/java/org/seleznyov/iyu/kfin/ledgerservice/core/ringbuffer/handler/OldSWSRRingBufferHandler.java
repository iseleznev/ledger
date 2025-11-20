package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;

public class OldSWSRRingBufferHandler implements RingBufferHandler {

    private static final VarHandle WRITE_OFFSET_VAR_HANDLE;
    private static final VarHandle PROCESS_OFFSET_VAR_HANDLE;
    private static final VarHandle WAL_SEQUENCE_ID_VAR_HANDLE;
    private static final VarHandle SNAPSHOT_ID_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            WRITE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                OldSWSRRingBufferHandler.class, "stampOffset", long.class);
            PROCESS_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                OldSWSRRingBufferHandler.class, "processOffset", long.class);
            WAL_SEQUENCE_ID_VAR_HANDLE = lookup.findVarHandle(
                OldSWSRRingBufferHandler.class, "walSequenceId", long.class);
            SNAPSHOT_ID_VAR_HANDLE = lookup.findVarHandle(
                OldSWSRRingBufferHandler.class, "snapshotSequenceId", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final MemorySegment memorySegment;
    private final long bufferSize;
    private final long halfBufferSize;
    private final boolean walSequenceIdNeeded;
    private final boolean snapshotIdNeeded;

    private long stampOffset;
    private long processOffset;
    private long walSequenceId;
    private long snapshotSequenceId;

    public OldSWSRRingBufferHandler(
        MemorySegment memorySegment,
        boolean walSequenceIdNeeded,
        boolean snapshotIdNeeded
    ) {
        this.memorySegment = memorySegment;
        this.bufferSize = memorySegment.byteSize();
        this.halfBufferSize = this.bufferSize >> 1;
        this.stampOffset = 0;
        this.processOffset = 0;
        this.walSequenceIdNeeded = walSequenceIdNeeded;
        this.snapshotIdNeeded = snapshotIdNeeded;
    }

    /**
     * Single writer - fence'ы достаточно, CAS не нужен
     */
    public boolean tryStampForward(RingBufferStamper ringBufferStamper, long walSequenceId, long snapshotSequenceId, int maxAttempts) {
        long recordSize = ringBufferStamper.stampRecordSize();
        if (recordSize <= 0) {
            recordSize = bufferSize;
        }

        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            // Читаем положение читателя
//            VarHandle.acquireFence();

            long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
            long nextStampOffset = (stampOffset + recordSize) % bufferSize;
            long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);


            long availableSize;
            if (currentStampOffset > currentProcessOffset) {
                availableSize = currentStampOffset < this.halfBufferSize
                    ? this.halfBufferSize - currentStampOffset
                    : this.bufferSize - currentStampOffset;
            } else if (currentProcessOffset > currentStampOffset) {
                availableSize = currentProcessOffset - currentStampOffset;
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

            ringBufferStamper.stamp(memorySegment, currentProcessOffset, availableSize, walSequenceId, snapshotSequenceId);
            if (walSequenceIdNeeded
                && currentProcessOffset >= this.halfBufferSize
                && nextStampOffset <= this.halfBufferSize
                && availableSize > 0
            ) {
                final long bufferStartSequenceId = (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this);
                final long bufferStartEntriesAhead = nextStampOffset / POSTGRES_ENTRY_RECORD_SIZE;
                if (bufferStartSequenceId < bufferStartEntriesAhead) {
                    throw new IllegalStateException("Buffer start wal sequence id is less than entries count in the buffer for buffer start sequence id = " + bufferStartSequenceId + ", entries count ahead = " + bufferStartEntriesAhead);
                }
                WAL_SEQUENCE_ID_VAR_HANDLE.set(this, walSequenceId - bufferStartEntriesAhead);
            }

            if (snapshotIdNeeded) {
                SNAPSHOT_ID_VAR_HANDLE.set(this, snapshotSequenceId);
            }
            WRITE_OFFSET_VAR_HANDLE.setRelease(this, nextStampOffset);

            return true;
        }

        return false;
    }

    /**
     * Single reader - fence'ы достаточно
     */
    @Override
    public long tryProcess(RingBufferProcessor processor, RingBufferHandler targetRingBuffer, int expectedSize, int recordSize) {
        final long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
        final long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);
        final long snapshotId = this.snapshotIdNeeded
            ? (long) SNAPSHOT_ID_VAR_HANDLE.get(this)
            : 0;
        final long walSequenceId = this.walSequenceIdNeeded
            ? (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this)
            : 0;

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
            memorySegment,
            targetRingBuffer,
            currentProcessOffset,
            -1,
            (int) availableSize,
            walSequenceId,
            snapshotId
        );


        final long nextProcessOffset = (currentProcessOffset + processedSize) % bufferSize;

        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, nextProcessOffset);

        return processedSize;
    }

    public long processOffset() {
        return (long) PROCESS_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    public long stampOffset() {
        return (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    public long readyToProcess(int expectedSize, int recordSize) {
        final long currentStampOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
        final long currentProcessOffset = (long) PROCESS_OFFSET_VAR_HANDLE.get(this);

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
        return availableSize;
    }

    public long processedForward(long processedSize) {
        final long nextProcessOffset = ((long) PROCESS_OFFSET_VAR_HANDLE.get(this) + processedSize) % bufferSize;
        PROCESS_OFFSET_VAR_HANDLE.setRelease(this, nextProcessOffset);
        return nextProcessOffset;
    }

    public MemorySegment memorySegment() {
        return memorySegment;
    }

    public long availableToRead() {
        VarHandle.acquireFence();
        long currentStampOffset = stampOffset;

        if (currentStampOffset >= processOffset) {
            return currentStampOffset - processOffset;
        } else {
            return bufferSize - processOffset + currentStampOffset;
        }
    }

    public long availableToWrite() {
        VarHandle.acquireFence();
        long currentReadOffset = processOffset;

        if (currentReadOffset > stampOffset) {
            return currentReadOffset - stampOffset;
        } else {
            return bufferSize - stampOffset + currentReadOffset;
        }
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