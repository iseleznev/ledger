package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;

import java.lang.foreign.MemorySegment;

public class MemoryCopyRingBufferStamper implements RingBufferStamper {

    private MemorySegment sourceMemorySegment;
    private long sourceOffset;


    public MemoryCopyRingBufferStamper(MemorySegment sourceMemorySegment) {
        this.sourceMemorySegment = sourceMemorySegment;
    }

    public MemoryCopyRingBufferStamper() {

    }

    @Override
    public void sourceOffset(long offset) {
        this.sourceOffset = offset;
    }

    @Override
    public void sourceMemorySegment(MemorySegment sourceMemorySegment) {
        this.sourceMemorySegment.copyFrom(sourceMemorySegment);
    }

    @Override
    public void stamp(MemorySegment memorySegment, long stampOffset, long availableSize, long walSequenceId, long stateSequenceId) {
        MemorySegment.copy(
            sourceMemorySegment,
            sourceOffset,
            memorySegment,
            stampOffset,
            availableSize
        );
    }

    @Override
    public long stampRecordSize() {
        return 0;
    }

    @Override
    public void setLongValue(long value) {
        throw new UnsupportedOperationException("Not supported for memory copy ring buffer stamper.");
    }
}
