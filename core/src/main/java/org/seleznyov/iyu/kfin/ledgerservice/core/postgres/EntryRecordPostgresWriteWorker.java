package org.seleznyov.iyu.kfin.ledgerservice.core.postgres;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

public class EntryRecordPostgresWriteWorker implements Runnable {

    private static final VarHandle STOPPED_VAR_HANDLE;
    private static final VarHandle WRITE_OFFSET_VAR_HANDLE;
    private static final VarHandle WRITE_SIZE_VAR_HANDLE;
    private static final VarHandle COMPLETE_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            STOPPED_VAR_HANDLE = lookup.findVarHandle(
                EntryRecordPostgresWriteWorker.class, "stopped", boolean.class);
            WRITE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                EntryRecordPostgresWriteWorker.class, "writeOffset", long.class);
            WRITE_SIZE_VAR_HANDLE = lookup.findVarHandle(
                EntryRecordPostgresWriteWorker.class, "writeBatchSize", int.class);
            COMPLETE_VAR_HANDLE = lookup.findVarHandle(
                EntryRecordPostgresWriteWorker.class, "complete", boolean.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }


    private final MemorySegment memorySegment;
    private final EntryRecordPostgresWriter entryRecordPostgresWriter;
    private final long arenaSize;
    private final int maxIdleSpins;
    private final long parkNanos;
    private long processedOffset;
    private long writeOffset;
    private int writeBatchSize;
    private boolean stopped;
    private boolean complete;


    public EntryRecordPostgresWriteWorker(
        MemorySegment memorySegment,
        EntryRecordPostgresWriter entryRecordPostgresWriter,
        long bufferSize,
        int maxIdleSpins,
        long parkNanos
    ) {
        this.memorySegment = memorySegment;
        this.entryRecordPostgresWriter = entryRecordPostgresWriter;
        this.arenaSize = bufferSize;
        this.maxIdleSpins = maxIdleSpins;
        this.parkNanos = parkNanos;
    }

    public void writeOffset(long writeOffset) {
        WRITE_OFFSET_VAR_HANDLE.setRelease(this, writeOffset);
    }

    public long writeOffset() {
        return (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
    }

    public int writeSize() {
        return (int) WRITE_SIZE_VAR_HANDLE.getAcquire(this);
    }

    public void writeSize(long writeSize) {
        WRITE_SIZE_VAR_HANDLE.setRelease(this, writeSize);
    }

    public void stop() {
        STOPPED_VAR_HANDLE.setRelease(this, true);
    }

    public boolean isWriting() {
        return !((boolean) COMPLETE_VAR_HANDLE.getAcquire(this));
    }

    @Override
    public void run() {
        int idleSpins = 0;

        while (!stopped) {
            final long sourceOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
            final int sourceBatchSize = (int) WRITE_SIZE_VAR_HANDLE.getAcquire(this);
            if (this.processedOffset != sourceOffset) {
                final long wroteSize = entryRecordPostgresWriter.write(memorySegment, sourceOffset, sourceBatchSize);
                processedOffset = (sourceOffset + wroteSize) % arenaSize;
//                this.processedOffset = sourceOffset + wroteSize;
//                if (this.processedOffset >= arenaSize) {
//                    this.processedOffset = this.processedOffset - arenaSize;
//                }
                if (this.processedOffset == (sourceOffset + sourceBatchSize) % arenaSize) {
                    COMPLETE_VAR_HANDLE.setRelease(this, true);
                }
                idleSpins = 0;
            } else {
                idleSpins++;
                handleIdle(idleSpins);
            }
        }
    }

    private void handleIdle(int idleSpins) {
        if (idleSpins < maxIdleSpins) {
            Thread.onSpinWait();
        } else {
            LockSupport.parkNanos(parkNanos);
        }
    }
}
