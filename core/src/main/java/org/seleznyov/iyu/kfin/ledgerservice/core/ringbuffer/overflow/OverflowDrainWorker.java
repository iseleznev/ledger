package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow;

import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.PipelineDefinitionCollector;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureManager;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureState;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

/**
 * Background worker для переноса записей из overflow queue в primary ring buffer.
 * Запускается в отдельном потоке и периодически проверяет overflow queue.
 */
public class OverflowDrainWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(OverflowDrainWorker.class);

    private static final VarHandle RUNNING_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            RUNNING_VAR_HANDLE = lookup.findVarHandle(
                OverflowDrainWorker.class, "running", boolean.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final PipelineDefinitionCollector.RingBufferDefinition definition;
    private final OverflowQueue overflowQueue;
    private final RingBufferHandler primaryBuffer;
    private final BackpressureManager backpressureManager;
    private final int maxDrainAttempts;

    // Параметры drain стратегии
    private static final long EMPTY_QUEUE_SLEEP_NANOS = 1_000_000_000L;    // 1 секунда если очередь пуста
    private static final long CRITICAL_STATE_SLEEP_NANOS = 100_000_000L;   // 100ms если primary перегружен
    private static final long DRAIN_CYCLE_SLEEP_NANOS = 10_000_000L;       // 10ms между drain циклами
    private static final long COMPACT_THRESHOLD = 1_000L;                   // Компактификация если < 1000 записей

    private boolean running;

    public OverflowDrainWorker(
        PipelineDefinitionCollector.RingBufferDefinition definition,
        OverflowQueue overflowQueue,
        RingBufferHandler primaryBuffer,
        BackpressureManager backpressureManager,
        int maxDrainAttempts
    ) {
        this.definition = definition;
        this.overflowQueue = overflowQueue;
        this.primaryBuffer = primaryBuffer;
        this.backpressureManager = backpressureManager;
        this.maxDrainAttempts = maxDrainAttempts;
        this.running = false;
    }

    @Override
    public void run() {
        RUNNING_VAR_HANDLE.setRelease(this, true);

        log.info("Overflow drain worker started for buffer: {}", ("buffer-" + definition.index()));

        long lastCompactTime = System.nanoTime();
        long totalDrained = 0;

        try {
            while ((boolean) RUNNING_VAR_HANDLE.getAcquire(this)) {
                try {
                    totalDrained += drainCycle();

                    // Периодическая компактификация (каждые 60 секунд)
                    long now = System.nanoTime();
                    if (now - lastCompactTime > 60_000_000_000L) {
                        compactIfNeeded();
                        lastCompactTime = now;
                    }

                } catch (Exception e) {
                    log.error("Error in overflow drain cycle for buffer: {}", ("buffer-" + definition.index()), e);
                    // Продолжаем работу после ошибки
                    LockSupport.parkNanos(1_000_000_000L); // 1 секунда паузы после ошибки
                }
            }
        } finally {
            log.info("Overflow drain worker stopped for buffer: {}, total drained: {}",
                ("buffer-" + definition.index()), totalDrained);
        }
    }

    /**
     * Один цикл drain операции.
     *
     * @return количество перенесенных записей
     */
    private long drainCycle() {
        long overflowSize = overflowQueue.size();

        // Проверка 1: Если overflow пуст, спим
        if (overflowSize == 0) {
            LockSupport.parkNanos(EMPTY_QUEUE_SLEEP_NANOS);
            return 0;
        }

        // Проверка 2: Можно ли drain в primary (проверяем backpressure)
        BackpressureState state = backpressureManager.getState(definition);

        if (state == BackpressureState.CRITICAL || state == BackpressureState.OVERFLOW) {
            // Primary buffer еще перегружен, ждем
            log.debug("Primary buffer {} in {} state, delaying drain", ("buffer-" + definition.index()), state);
            LockSupport.parkNanos(CRITICAL_STATE_SLEEP_NANOS);
            return 0;
        }

        // Проверка 3: Вычисляем batch size для drain
        long maxRecords = calculateDrainBatchSize(state, overflowSize);

        if (maxRecords == 0) {
            LockSupport.parkNanos(CRITICAL_STATE_SLEEP_NANOS);
            return 0;
        }

        // Выполняем drain
        long drained = overflowQueue.drain(primaryBuffer, maxRecords, maxDrainAttempts);

        if (drained > 0) {
            log.info("Drained {} records from overflow queue to primary buffer: {}, {} remaining",
                drained, ("buffer-" + definition.index()), overflowSize - drained);

            // Если успешно перенесли данные, можем попробовать reset backpressure
            if (overflowSize - drained == 0) {
                backpressureManager.reset(definition);
                log.info("Overflow queue emptied for buffer: {}, backpressure reset", ("buffer-" + definition.index()));
            }
        }

        // Пауза между drain циклами
        LockSupport.parkNanos(DRAIN_CYCLE_SLEEP_NANOS);

        return drained;
    }

    /**
     * Вычисляет размер batch для drain на основе состояния backpressure.
     */
    private long calculateDrainBatchSize(BackpressureState state, long overflowSize) {
        long maxBatch = switch (state) {
            case NORMAL -> 1_000L;      // Агрессивный drain при нормальной загрузке
            case WARNING -> 100L;       // Умеренный drain при предупреждении
            case CRITICAL, OVERFLOW -> 0L;  // Не drain при критической загрузке
        };

        return Math.min(maxBatch, overflowSize);
    }

    /**
     * Компактификация overflow queue если размер небольшой.
     */
    private void compactIfNeeded() {
        long size = overflowQueue.size();
        if (size < COMPACT_THRESHOLD) {
            overflowQueue.compact();
            log.debug("Overflow queue compacted for buffer: {}", ("buffer-" + definition.index()));
        }
    }

    /**
     * Остановить worker.
     */
    public void stop() {
        RUNNING_VAR_HANDLE.setRelease(this, false);
    }

    /**
     * Проверить, работает ли worker.
     */
    public boolean isRunning() {
        return (boolean) RUNNING_VAR_HANDLE.getAcquire(this);
    }

    /**
     * Получить overflow queue (для мониторинга).
     */
    public OverflowQueue getOverflowQueue() {
        return overflowQueue;
    }
}