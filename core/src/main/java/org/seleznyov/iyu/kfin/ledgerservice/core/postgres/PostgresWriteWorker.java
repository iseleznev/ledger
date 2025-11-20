package org.seleznyov.iyu.kfin.ledgerservice.core.postgres;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.sql.SQLException;
import java.util.concurrent.locks.LockSupport;

/**
 * Worker поток для PostgreSQL COPY operations.
 *
 * Lifecycle:
 * 1. run() → initialize() PostgresWriter (if needed)
 * 2. Event loop обрабатывает write operations
 * 3. Shutdown → close() PostgresWriter
 */
public class PostgresWriteWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(PostgresWriteWorker.class);

    private static final VarHandle STOPPED_VAR_HANDLE;
    private static final VarHandle WRITE_OFFSET_VAR_HANDLE;
    private static final VarHandle WRITE_SIZE_VAR_HANDLE;
    private static final VarHandle COMPLETE_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            STOPPED_VAR_HANDLE = lookup.findVarHandle(
                PostgresWriteWorker.class, "stopped", boolean.class);
            WRITE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
                PostgresWriteWorker.class, "writeOffset", long.class);
            WRITE_SIZE_VAR_HANDLE = lookup.findVarHandle(
                PostgresWriteWorker.class, "writeBatchSize", int.class);
            COMPLETE_VAR_HANDLE = lookup.findVarHandle(
                PostgresWriteWorker.class, "complete", boolean.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }


    private final MemorySegment memorySegment;
    private final PostgresWriter postgresWriter;
    private final long arenaSize;
    private final int maxIdleSpins;
    private final long parkNanos;
    private long processedOffset;
    private long writeOffset;
    private int writeBatchSize;
    private boolean stopped;
    private boolean complete;


    public PostgresWriteWorker(
        MemorySegment memorySegment,
        PostgresWriter postgresWriter,
        long bufferSize,
        int maxIdleSpins,
        long parkNanos
    ) {
        this.memorySegment = memorySegment;
        this.postgresWriter = postgresWriter;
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
        try {
            // Initialize PostgresWriter (dedicated connection if needed)
            postgresWriter.initialize();
            log.info("PostgresWriteWorker initialized successfully");

            int idleSpins = 0;

            while (!stopped) {
                final long sourceOffset = (long) WRITE_OFFSET_VAR_HANDLE.getAcquire(this);
                final int sourceBatchSize = (int) WRITE_SIZE_VAR_HANDLE.getAcquire(this);

                if (this.processedOffset != sourceOffset) {
                    final long writtenSize = postgresWriter.write(memorySegment, sourceOffset, sourceBatchSize);
                    processedOffset = (sourceOffset + writtenSize) % arenaSize;

                    if (this.processedOffset == (sourceOffset + sourceBatchSize) % arenaSize) {
                        COMPLETE_VAR_HANDLE.setRelease(this, true);
                    }
                    idleSpins = 0;
                } else {
                    idleSpins++;
                    handleIdle(idleSpins);
                }
            }

        } catch (SQLException e) {
            log.error("Failed to initialize PostgresWriter", e);
            throw new RuntimeException("PostgresWriteWorker initialization failed", e);
        } finally {
            // Cleanup: close dedicated connection
            try {
                postgresWriter.close();
                log.info("PostgresWriteWorker cleaned up successfully");
            } catch (SQLException e) {
                log.error("Failed to close PostgresWriter", e);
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
