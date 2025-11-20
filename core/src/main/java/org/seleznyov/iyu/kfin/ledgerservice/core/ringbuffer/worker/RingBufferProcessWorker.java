package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

public interface RingBufferProcessWorker<T extends RingBufferHandler> extends Runnable {

    void stop();

    boolean isRunning();

    T getRingBuffer();

    /**
     * Устанавливает новый размер батча для обработки.
     * Метод потокобезопасен и может вызываться во время работы worker'а.
     *
     * @param newBatchSize новый размер батча в байтах
     */
    void setBatchSize(int newBatchSize);

    /**
     * Получает текущий размер батча.
     *
     * @return текущий размер батча в байтах
     */
    int getBatchSize();
}
