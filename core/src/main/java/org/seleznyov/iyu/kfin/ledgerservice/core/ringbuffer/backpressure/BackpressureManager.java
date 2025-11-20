package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure;

import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.RingBufferDefinition;

/**
 * Менеджер backpressure для управления загрузкой ring buffer.
 * Предотвращает потерю данных через контроль потока записи.
 */
public interface BackpressureManager {

    /**
     * Проверяет, можно ли продолжать обработку транзакций.
     * Вызывается ПЕРЕД применением изменений к in-memory state.
     *
     * @param definition буфер для проверки
     * @return true если можно обрабатывать, false если нужна пауза
     */
    boolean canProcess(RingBufferDefinition definition);

    /**
     * Блокирует текущий поток до снятия backpressure.
     * Используется когда НЕЛЬЗЯ продолжать (критическая перегрузка).
     *
     * @param definition буфер для ожидания
     * @throws InterruptedException если поток был прерван
     */
    void awaitBackpressureRelief(RingBufferDefinition definition) throws InterruptedException;

    /**
     * Callback при успешной записи в буфер.
     *
     * @param definition буфер, в который произошла запись
     */
    void recordSuccess(RingBufferDefinition definition);

    /**
     * Callback при неудачной записи в буфер.
     *
     * @param definition буфер, в который не удалось записать
     */
    void recordFailure(RingBufferDefinition definition);

    /**
     * Получить текущее состояние backpressure.
     *
     * @param definition буфер для проверки
     * @return текущее состояние
     */
    BackpressureState getState(RingBufferDefinition definition);

    /**
     * Применить паузу соответствующую текущему состоянию backpressure.
     * Вызывается между обработкой транзакций для throttling.
     *
     * @param definition буфер для проверки
     */
    void applyBackpressureDelay(RingBufferDefinition definition);

    /**
     * Сброс состояния backpressure (например, после успешного drain overflow).
     *
     * @param definition буфер для сброса
     */
    void reset(RingBufferDefinition definition);
}