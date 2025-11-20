package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper;

import java.lang.foreign.MemorySegment;

public interface RingBufferStamper {
    void stamp(MemorySegment memorySegment, long stampOffset, long availableSize, long walSequenceId, long stateSequenceId);

    void setLongValue(long value);

    void sourceOffset(long offset);

    void sourceMemorySegment(MemorySegment sourceMemorySegment);

    long stampRecordSize();
}
