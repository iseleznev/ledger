package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

/**
 * Персистентная overflow очередь для гарантии сохранения данных при переполнении ring buffer.
 * Используется как failover механизм когда primary buffer не может принять запись.
 */
public interface OverflowQueue {

    /**
     * Записывает запись в overflow queue.
     * БЛОКИРУЮЩАЯ операция с гарантией записи на диск (fsync).
     *
     * @param stamper stamper для записи данных
     * @param walSequenceId sequence ID для WAL
     * @param snapshotSequenceId sequence ID для snapshot
     * @return sequence ID в overflow queue
     */
    long enqueue(RingBufferStamper stamper, long walSequenceId, long snapshotSequenceId);

    /**
     * Пытается переместить записи из overflow в primary buffer.
     * Вызывается периодически background процессом (OverflowDrainWorker).
     *
     * @param ringBufferHandler целевой ring buffer для переноса
     * @param maxRecords максимальное количество записей для переноса
     * @param maxAttempts максимальное количество попыток записи в primary buffer
     * @return количество успешно перенесенных записей
     */
    long drain(RingBufferHandler ringBufferHandler, long maxRecords, int maxAttempts);

    /**
     * Получить текущий размер overflow queue (количество ожидающих записей).
     *
     * @return количество записей в очереди
     */
    long size();

    /**
     * Получить общее количество записей, когда-либо добавленных в overflow.
     *
     * @return общее количество записей
     */
    long getTotalEnqueued();

    /**
     * Получить общее количество записей, успешно перенесенных в primary buffer.
     *
     * @return общее количество drained записей
     */
    long getTotalDrained();

    /**
     * Очистить все успешно обработанные записи (compact).
     * Освобождает дисковое пространство.
     */
    void compact();

    /**
     * Закрыть overflow queue и освободить ресурсы.
     */
    void close();
}