package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure;

/**
 * Состояние backpressure для ring buffer.
 * Определяет уровень перегрузки и стратегию обработки.
 */
public enum BackpressureState {
    /**
     * Нормальная работа (utilization < 60%).
     * Обработка на полной скорости без задержек.
     */
    NORMAL,

    /**
     * Предупреждение (utilization 60-80%).
     * Небольшие задержки для предотвращения перегрузки.
     */
    WARNING,

    /**
     * Критическая загрузка (utilization 80-95%).
     * Агрессивное торможение, увеличенные паузы.
     */
    CRITICAL,

    /**
     * Переполнение (utilization > 95%).
     * Использование overflow queue, максимальные паузы.
     */
    OVERFLOW
}