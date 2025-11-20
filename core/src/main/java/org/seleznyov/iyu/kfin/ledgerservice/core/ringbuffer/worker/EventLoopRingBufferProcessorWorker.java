package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker;

import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.DefaultRingBufferMetrics;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

/**
 * Event loop for MWSR (Multiple Writer Single Reader) ring buffer using Memory Segment approach.
 * Minimal GC pressure design - no allocations in hot path.
 */
public class EventLoopRingBufferProcessorWorker implements Runnable {

    private static final VarHandle RUNNING_VAR_HANDLE;
    private static final VarHandle BATCH_SIZE_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            RUNNING_VAR_HANDLE = lookup.findVarHandle(
                EventLoopRingBufferProcessorWorker.class, "running", boolean.class);
            BATCH_SIZE_VAR_HANDLE = lookup.findVarHandle(
                EventLoopRingBufferProcessorWorker.class, "expectedBatchSize", int.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final RingBufferHandler processRingBuffer;
    private final RingBufferHandler[] targetRingBuffers;
    private final RingBufferProcessor processor;
    private final EventLoopRingBufferSelector ringBufferSelector;
    private int expectedBatchSize;  // Accessed via VarHandle, not volatile
    private final int recordSize;
    private final int maxIdleSpins;
    private final long parkNanos;

    // Metrics collection (optional)
    private final DefaultRingBufferMetrics metrics;
    private final int metricsCollectionIterations;
    private final long metricsCollectionIntervalNanos;

    private boolean running;

    public EventLoopRingBufferProcessorWorker(
        RingBufferHandler processRingBuffer,
        RingBufferHandler[] targetRingBuffers,
        RingBufferProcessor processor,
        EventLoopRingBufferSelector ringBufferSelector,
        int expectedBatchSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos
    ) {
        this(processRingBuffer, targetRingBuffers, processor, ringBufferSelector, expectedBatchSize, recordSize, maxIdleSpins, parkNanos, null, 0, 0);
    }

    public EventLoopRingBufferProcessorWorker(
        RingBufferHandler processRingBuffer,
        RingBufferProcessor processor,
        EventLoopRingBufferSelector ringBufferSelector,
        int expectedBatchSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos
    ) {
        this(processRingBuffer, null, processor, ringBufferSelector, expectedBatchSize, recordSize, maxIdleSpins, parkNanos, null, 0, 0);
    }

    public EventLoopRingBufferProcessorWorker(
        RingBufferHandler processRingBuffer,
        RingBufferHandler[] targetRingBuffers,
        RingBufferProcessor processor,
        EventLoopRingBufferSelector ringBufferSelector,
        int expectedBatchSize,
        int recordSize,
        int maxIdleSpins,
        long parkNanos,
        DefaultRingBufferMetrics metrics,
        int metricsCollectionIterations,
        long metricsCollectionIntervalNanos
    ) {
        this.processRingBuffer = processRingBuffer;
        this.targetRingBuffers = targetRingBuffers;
        this.processor = processor;
        this.ringBufferSelector = ringBufferSelector;
        this.expectedBatchSize = expectedBatchSize;
        this.recordSize = recordSize;
        this.maxIdleSpins = maxIdleSpins;
        this.parkNanos = parkNanos;
        this.metrics = metrics;
        this.metricsCollectionIterations = metricsCollectionIterations;
        this.metricsCollectionIntervalNanos = metricsCollectionIntervalNanos;
        this.running = false;
    }

    @Override
    public void run() {
        RUNNING_VAR_HANDLE.setRelease(this, true);

        int idleSpins = 0;
        long iterationCount = 0;
        long lastMetricsCollectionTime = System.nanoTime();
        boolean metricsEnabled = metrics != null && metricsCollectionIterations > 0;

        while ((boolean) RUNNING_VAR_HANDLE.getAcquire(this)) {
            final int batchSize = (int) BATCH_SIZE_VAR_HANDLE.getAcquire(this);

            long cycleStart = 0;
            if (metricsEnabled) {
                cycleStart = System.nanoTime();
            }

            final RingBufferHandler targetRingBuffer = ringBufferSelector.ringBuffer(processRingBuffer, targetRingBuffers, processor.processOffset());
            long processed = processRingBuffer.tryProcess(processor, targetRingBuffer, batchSize, recordSize);

            if (processed > 0) {
                idleSpins = 0;

                // Collect metrics if enabled
                if (metricsEnabled) {
                    long cycleEnd = System.nanoTime();
                    long cycleTime = cycleEnd - cycleStart;

                    iterationCount++;

                    // Check if we should collect metrics
                    if (iterationCount % metricsCollectionIterations == 0) {
                        long timeSinceLastCollection = cycleEnd - lastMetricsCollectionTime;

                        if (timeSinceLastCollection >= metricsCollectionIntervalNanos) {
                            long recordsProcessed = processed / recordSize;
                            metrics.recordProcessed(recordsProcessed, cycleTime);
                            metrics.recordActiveTime(cycleTime);
                            lastMetricsCollectionTime = cycleEnd;
                        }
                    }
                }
            } else {
                idleSpins++;

                // Collect idle time metrics if enabled
                if (metricsEnabled && idleSpins == maxIdleSpins) {
                    long cycleEnd = System.nanoTime();
                    long idleTime = cycleEnd - cycleStart;

                    long timeSinceLastCollection = cycleEnd - lastMetricsCollectionTime;
                    if (timeSinceLastCollection >= metricsCollectionIntervalNanos) {
                        metrics.recordIdleTime(idleTime);
                        lastMetricsCollectionTime = cycleEnd;
                    }
                }

                handleIdle(idleSpins);
            }
        }
    }

    public void stop() {
        RUNNING_VAR_HANDLE.setRelease(this, false);
    }

    public boolean isRunning() {
        return (boolean) RUNNING_VAR_HANDLE.getAcquire(this);
    }

    private void handleIdle(int idleSpins) {
        if (idleSpins < maxIdleSpins) {
            Thread.onSpinWait();
        } else {
            LockSupport.parkNanos(parkNanos);
        }
    }

    public RingBufferHandler getProcessRingBuffer() {
        return processRingBuffer;
    }

    /**
     * Устанавливает новый размер батча для обработки.
     * Метод потокобезопасен и может вызываться во время работы worker'а.
     *
     * @param newBatchSize новый размер батча в байтах
     */
    public void setBatchSize(int newBatchSize) {
        BATCH_SIZE_VAR_HANDLE.setRelease(this, newBatchSize);
    }

    /**
     * Получает текущий размер батча.
     *
     * @return текущий размер батча в байтах
     */
    public int getBatchSize() {
        return (int) BATCH_SIZE_VAR_HANDLE.getAcquire(this);
    }
}
