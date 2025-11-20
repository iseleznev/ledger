package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

public interface RingBufferHandler {

    long tryProcess(
        RingBufferProcessor processor,
        RingBufferHandler targetRingBuffer,
        int expectedSize,
        int recordSize
    );

    MemorySegment memorySegment();

    long acquireWriteOffset();

    long getWriteOffset();

    long acquireProcessOffset();

    long getProcessOffset();

    long getBufferSize();

    void releaseWriteOffset(long writeOffset);

    void setWriteOffset(long writeOffset);

    void releaseProcessOffset(long processOffset);

    void setProcessOffset(long processOffset);

    boolean compareAndSetWriteOffset(long expectedWriteOffset, long newWriteOffset);

    boolean walSequenceIdNeeded();

    boolean snapshotIdNeeded();

    long getWalSequenceId();

    void setWalSequenceId(long walSequenceId);

    long getSnapshotId();

    void setSnapshotId(long snapshotId);

    void resizeBuffer(Arena arena, long newBufferSize);
}
