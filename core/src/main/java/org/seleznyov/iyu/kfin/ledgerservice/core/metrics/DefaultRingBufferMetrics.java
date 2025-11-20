package org.seleznyov.iyu.kfin.ledgerservice.core.metrics;

import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.RingBufferDefinition;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureManager;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureState;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow.GuaranteedWriter;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Реализация сбора метрик для ring buffer'а.
 * Использует VarHandle для потокобезопасного доступа к данным.
 */
public class DefaultRingBufferMetrics implements RingBufferMetrics {

    private static final VarHandle LAST_UPDATE_VAR_HANDLE;
    private static final VarHandle PROCESSED_RECORDS_VAR_HANDLE;
    private static final VarHandle DROPPED_RECORDS_VAR_HANDLE;
    private static final VarHandle TOTAL_LATENCY_VAR_HANDLE;
    private static final VarHandle IDLE_TIME_VAR_HANDLE;
    private static final VarHandle ACTIVE_TIME_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            LAST_UPDATE_VAR_HANDLE = lookup.findVarHandle(
                DefaultRingBufferMetrics.class, "lastUpdateTimestamp", long.class);
            PROCESSED_RECORDS_VAR_HANDLE = lookup.findVarHandle(
                DefaultRingBufferMetrics.class, "processedRecords", long.class);
            DROPPED_RECORDS_VAR_HANDLE = lookup.findVarHandle(
                DefaultRingBufferMetrics.class, "droppedRecords", long.class);
            TOTAL_LATENCY_VAR_HANDLE = lookup.findVarHandle(
                DefaultRingBufferMetrics.class, "totalLatencyNanos", long.class);
            IDLE_TIME_VAR_HANDLE = lookup.findVarHandle(
                DefaultRingBufferMetrics.class, "idleTimeNanos", long.class);
            ACTIVE_TIME_VAR_HANDLE = lookup.findVarHandle(
                DefaultRingBufferMetrics.class, "activeTimeNanos", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final RingBufferHandler ringBufferHandler;
    private final long bufferSize;
    private final int recordSize;

    // Counters
    private long processedRecords;
    private long droppedRecords;
    private long totalLatencyNanos;
    private long idleTimeNanos;
    private long activeTimeNanos;
    private long lastUpdateTimestamp;

    // Previous state for calculating deltas
    private long previousProcessedRecords;
    private long previousTimestamp;

    // Overflow and backpressure support (optional)
    private GuaranteedWriter guaranteedWriter;
    private BackpressureManager backpressureManager;
    private RingBufferDefinition definition;

    public DefaultRingBufferMetrics(
        RingBufferHandler ringBufferHandler,
        long bufferSize,
        int recordSize
    ) {
        this.ringBufferHandler = ringBufferHandler;
        this.bufferSize = bufferSize;
        this.recordSize = recordSize;
        this.lastUpdateTimestamp = System.currentTimeMillis();
        this.previousTimestamp = System.currentTimeMillis();
        this.guaranteedWriter = null;
        this.backpressureManager = null;
        this.definition = null;
    }

    /**
     * Устанавливает GuaranteedWriter для отслеживания overflow метрик.
     */
    public void setGuaranteedWriter(GuaranteedWriter guaranteedWriter) {
        this.guaranteedWriter = guaranteedWriter;
    }

    /**
     * Устанавливает BackpressureManager и definition для отслеживания backpressure состояния.
     */
    public void setBackpressureManager(BackpressureManager backpressureManager, RingBufferDefinition definition) {
        this.backpressureManager = backpressureManager;
        this.definition = definition;
    }

    @Override
    public double getUtilization() {
        long pending = getPendingRecords();
        long capacity = bufferSize / recordSize;
        return capacity > 0 ? (double) pending / capacity : 0.0;
    }

    @Override
    public long getThroughput() {
        long currentTimestamp = (long) LAST_UPDATE_VAR_HANDLE.getAcquire(this);
        long currentProcessed = (long) PROCESSED_RECORDS_VAR_HANDLE.getAcquire(this);

        long timeDeltaMs = currentTimestamp - previousTimestamp;
        if (timeDeltaMs <= 0) {
            return 0;
        }

        long processedDelta = currentProcessed - previousProcessedRecords;
        return (processedDelta * 1000) / timeDeltaMs;
    }

    @Override
    public long getAverageLatencyNanos() {
        long processed = (long) PROCESSED_RECORDS_VAR_HANDLE.getAcquire(this);
        long totalLatency = (long) TOTAL_LATENCY_VAR_HANDLE.getAcquire(this);

        return processed > 0 ? totalLatency / processed : 0;
    }

    @Override
    public long getDroppedRecords() {
        return (long) DROPPED_RECORDS_VAR_HANDLE.getAcquire(this);
    }

    @Override
    public long getProcessedRecords() {
        return (long) PROCESSED_RECORDS_VAR_HANDLE.getAcquire(this);
    }

    @Override
    public long getBufferSize() {
        return bufferSize;
    }

    @Override
    public long getPendingRecords() {
        if (ringBufferHandler instanceof SWSRRingBufferHandler handler) {
            long available = handler.stampOffset() - handler.processOffset();
            return available > 0 ? available / recordSize : 0;
        } else if (ringBufferHandler instanceof PipelineSWSRRingBufferHandler handler) {
            // For pipeline buffers, use stamp offset to estimate pending
            return handler.stampOffset() / recordSize;
        }
        return 0;
    }

    @Override
    public double getIdleTimePercentage() {
        long idle = (long) IDLE_TIME_VAR_HANDLE.getAcquire(this);
        long active = (long) ACTIVE_TIME_VAR_HANDLE.getAcquire(this);
        long total = idle + active;

        return total > 0 ? (double) idle / total : 0.0;
    }

    @Override
    public void reset() {
        PROCESSED_RECORDS_VAR_HANDLE.setRelease(this, 0L);
        DROPPED_RECORDS_VAR_HANDLE.setRelease(this, 0L);
        TOTAL_LATENCY_VAR_HANDLE.setRelease(this, 0L);
        IDLE_TIME_VAR_HANDLE.setRelease(this, 0L);
        ACTIVE_TIME_VAR_HANDLE.setRelease(this, 0L);
        LAST_UPDATE_VAR_HANDLE.setRelease(this, System.currentTimeMillis());

        this.previousProcessedRecords = 0;
        this.previousTimestamp = System.currentTimeMillis();
    }

    @Override
    public void update() {
        long currentTimestamp = System.currentTimeMillis();

        // Pull: read current processedRecords from handler
        long currentProcessedBytes = readProcessedBytesFromHandler();
        long currentProcessedRecords = currentProcessedBytes / recordSize;

        // Save snapshot for throughput calculation
        this.previousProcessedRecords = (long) PROCESSED_RECORDS_VAR_HANDLE.getAcquire(this);
        this.previousTimestamp = (long) LAST_UPDATE_VAR_HANDLE.getVolatile(this);

        // Update current values
        PROCESSED_RECORDS_VAR_HANDLE.setRelease(this, currentProcessedRecords);
        LAST_UPDATE_VAR_HANDLE.setRelease(this, currentTimestamp);
    }

    /**
     * Читает количество обработанных байт из handler (Pull подход).
     * Не требует вызовов из worker - читает напрямую из handler state.
     */
    private long readProcessedBytesFromHandler() {
        if (ringBufferHandler instanceof SWSRRingBufferHandler handler) {
            return handler.processOffset();
        } else if (ringBufferHandler instanceof PipelineSWSRRingBufferHandler handler) {
            // For pipeline buffers, use stamp offset as approximation
            return handler.stampOffset();
        } else if (ringBufferHandler instanceof MWSRRingBufferHandler handler) {
            return handler.processOffset();
        }
        return 0;
    }

    @Override
    public long getLastUpdateTimestamp() {
        return (long) LAST_UPDATE_VAR_HANDLE.getAcquire(this);
    }

    // Methods for updating metrics from workers

    public void recordProcessed(long count, long latencyNanos) {
        PROCESSED_RECORDS_VAR_HANDLE.getAndAdd(this, count);
        TOTAL_LATENCY_VAR_HANDLE.getAndAdd(this, latencyNanos);
    }

    public void recordDropped(long count) {
        DROPPED_RECORDS_VAR_HANDLE.getAndAdd(this, count);
    }

    public void recordIdleTime(long nanos) {
        IDLE_TIME_VAR_HANDLE.getAndAdd(this, nanos);
    }

    public void recordActiveTime(long nanos) {
        ACTIVE_TIME_VAR_HANDLE.getAndAdd(this, nanos);
    }

    // Overflow metrics implementation

    @Override
    public long getOverflowQueueSize() {
        return guaranteedWriter != null ? guaranteedWriter.getOverflowSize() : 0;
    }

    @Override
    public long getTotalOverflowWrites() {
        return guaranteedWriter != null ? guaranteedWriter.getTotalOverflowWrites() : 0;
    }

    @Override
    public long getTotalDrainedFromOverflow() {
        return guaranteedWriter != null ? guaranteedWriter.getTotalDrained() : 0;
    }

    @Override
    public BackpressureState getBackpressureState() {
        if (backpressureManager != null && definition != null) {
            return backpressureManager.getState(definition);
        }
        return null;
    }
}