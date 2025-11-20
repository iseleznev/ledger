package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow;

import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.RingBufferMetrics;
import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.PipelineDefinitionCollector;
import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.RingBufferDefinition;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureManager;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureState;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Гарантированная запись в ring buffer с fallback на overflow queue.
 * Обеспечивает zero data loss через многоуровневую стратегию:
 * 1. Попытка записи в primary buffer (fast path)
 * 2. При неудаче - запись в overflow queue (safe path)
 * 3. Уведомление backpressure manager
 */
public class GuaranteedWriter {

    private static final Logger log = LoggerFactory.getLogger(GuaranteedWriter.class);

    private final RingBufferDefinition definition;
    private final RingBufferHandler primaryBuffer;
    private final OverflowQueue overflowQueue;
    private final BackpressureManager backpressureManager;
    private final RingBufferMetrics metrics;

    public GuaranteedWriter(
        RingBufferDefinition definition,
        RingBufferHandler primaryBuffer,
        OverflowQueue overflowQueue,
        BackpressureManager backpressureManager,
        RingBufferMetrics metrics
    ) {
        this.definition = definition;
        this.primaryBuffer = primaryBuffer;
        this.overflowQueue = overflowQueue;
        this.backpressureManager = backpressureManager;
        this.metrics = metrics;
    }

    /**
     * ГАРАНТИРОВАННАЯ запись в ring buffer с сохранением FIFO порядка.
     *
     * Алгоритм:
     * 0. КРИТИЧНО: Проверка overflow queue - если не пуст, новые записи идут в overflow
     * 1. Проверка backpressure состояния
     * 2. Попытка записи в primary buffer (fast path)
     * 3. При неудаче - запись в overflow queue (safe path)
     * 4. Уведомление backpressure manager
     *
     * ВАЖНО: Если overflow не пуст, ВСЕ новые записи ДОЛЖНЫ идти в overflow,
     * чтобы гарантировать FIFO порядок обработки (критично для финансовых операций).
     *
     * @param stamper stamper для записи данных
     * @param walSequenceId sequence ID для WAL
     * @param snapshotSequenceId sequence ID для snapshot
     * @param maxAttempts максимальное количество попыток записи в primary buffer
     * @return true если записано в primary buffer, false если в overflow queue
     */
    public boolean guaranteedWrite(
        RingBufferStamper stamper,
        long walSequenceId,
        long snapshotSequenceId,
        int maxAttempts
    ) {
        // Уровень 0: КРИТИЧЕСКАЯ ПРОВЕРКА - сохранение FIFO порядка
        // Если overflow не пуст, новая запись ДОЛЖНА идти в overflow,
        // чтобы не обогнать старые записи из overflow
        long currentOverflowSize = overflowQueue.size();
        if (currentOverflowSize > 0) {
            writeToOverflow(stamper, walSequenceId, snapshotSequenceId);
            backpressureManager.recordFailure(definition);
            recordDropped();

            log.debug("Write redirected to overflow (FIFO ordering): buffer={}, walSeqId={}, overflowSize={}",
                definition.index(), walSequenceId, currentOverflowSize);

            return false;
        }

        // Уровень 1: Проверка backpressure ПЕРЕД записью
        BackpressureState state = backpressureManager.getState(definition);

        if (state == BackpressureState.OVERFLOW) {
            // При OVERFLOW сразу идем в overflow queue, не тратим время на попытки
            writeToOverflow(stamper, walSequenceId, snapshotSequenceId);
            backpressureManager.recordFailure(definition);
            recordDropped();
            return false;
        }

        // Уровень 2: Попытка записи в primary buffer
        int attempts = calculateAttempts(state, maxAttempts);
        boolean stamped = tryStampToPrimaryBuffer(stamper, walSequenceId, snapshotSequenceId, attempts);

        if (stamped) {
            // SUCCESS: fast path
            backpressureManager.recordSuccess(definition);
            return true;
        }

        // Уровень 3: Запись в overflow queue (safe path)
        writeToOverflow(stamper, walSequenceId, snapshotSequenceId);

        // Уровень 4: Уведомление о failure
        backpressureManager.recordFailure(definition);
        recordDropped();

        return false;
    }

    /**
     * Пытается записать в primary buffer без fallback на overflow.
     * Используется когда overflow не желателен (например, для некритичных данных).
     *
     * @return true если успешно записано
     */
    public boolean tryWrite(
        RingBufferStamper stamper,
        long walSequenceId,
        long snapshotSequenceId,
        int maxAttempts
    ) {
        boolean stamped = tryStampToPrimaryBuffer(stamper, walSequenceId, snapshotSequenceId, maxAttempts);

        if (stamped) {
            backpressureManager.recordSuccess(definition);
        } else {
            backpressureManager.recordFailure(definition);
            recordDropped();
        }

        return stamped;
    }

    /**
     * Записывает в overflow queue.
     */
    private void writeToOverflow(
        RingBufferStamper stamper,
        long walSequenceId,
        long snapshotSequenceId
    ) {
        try {
            long overflowIndex = overflowQueue.enqueue(stamper, walSequenceId, snapshotSequenceId);

            log.warn("Record written to overflow queue: buffer={}, walSeqId={}, snapshotSeqId={}, overflowIndex={}, overflowSize={}",
                definition.index(), walSequenceId, snapshotSequenceId, overflowIndex, overflowQueue.size());

            // Алерт при большом размере overflow
            long overflowSize = overflowQueue.size();
            if (overflowSize > 10_000) {
                log.error("CRITICAL: Overflow queue size exceeded 10,000 records: buffer={}, size={}",
                    definition.index(), overflowSize);
            } else if (overflowSize > 1_000) {
                log.warn("WARNING: Overflow queue size exceeded 1,000 records: buffer={}, size={}",
                    definition.index(), overflowSize);
            }

        } catch (Exception e) {
            // Это критическая ошибка - даже overflow не смог принять запись!
            log.error("FATAL: Failed to write to overflow queue: buffer={}, walSeqId={}, snapshotSeqId={}",
                definition.index(), walSequenceId, snapshotSequenceId, e);
            throw new RuntimeException("Failed to write to overflow queue - data loss risk!", e);
        }
    }

    /**
     * Пытается записать в primary buffer с учетом типа handler.
     */
    private boolean tryStampToPrimaryBuffer(
        RingBufferStamper stamper,
        long walSeqId,
        long snapshotSeqId,
        int maxAttempts
    ) {
        if (primaryBuffer instanceof SWSRRingBufferHandler handler) {
            return handler.tryStampForward(stamper, walSeqId, snapshotSeqId, maxAttempts);
        } else if (primaryBuffer instanceof PipelineSWSRRingBufferHandler handler) {
            return handler.tryStampForward(stamper, walSeqId, snapshotSeqId, maxAttempts);
        } else {
            log.error("Unsupported ring buffer handler type: {}", primaryBuffer.getClass());
            return false;
        }
    }

    /**
     * Вычисляет количество попыток записи на основе состояния backpressure.
     */
    private int calculateAttempts(BackpressureState state, int maxAttempts) {
        return switch (state) {
            case NORMAL -> maxAttempts;
            case WARNING -> Math.max(maxAttempts / 2, 5);
            case CRITICAL -> Math.max(maxAttempts / 4, 3);
            case OVERFLOW -> 1; // Минимальная попытка
        };
    }

    /**
     * Записывает в метрику dropped record.
     * Для overflow queue "dropped" означает "ушло в overflow" (не потеряно, но не в primary).
     */
    private void recordDropped() {
        if (metrics instanceof org.seleznyov.iyu.kfin.ledgerservice.core.metrics.DefaultRingBufferMetrics defaultMetrics) {
            defaultMetrics.recordDropped(1);
        }
    }

    /**
     * Получить количество записей в overflow queue.
     */
    public long getOverflowSize() {
        return overflowQueue.size();
    }

    /**
     * Получить общее количество записей, ушедших в overflow.
     */
    public long getTotalOverflowWrites() {
        return overflowQueue.getTotalEnqueued();
    }

    /**
     * Получить общее количество записей, перенесенных из overflow.
     */
    public long getTotalDrained() {
        return overflowQueue.getTotalDrained();
    }
}