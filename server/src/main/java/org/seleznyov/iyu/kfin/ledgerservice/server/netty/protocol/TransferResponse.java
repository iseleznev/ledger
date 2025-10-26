package org.seleznyov.iyu.kfin.ledgerservice.server.netty.protocol;

/**
 * Синхронный ответ на transfer запрос (immediate response).
 *
 * Этот ответ возвращается немедленно и показывает, был ли запрос принят в обработку.
 * Финальный результат обработки (успех/отказ) будет отправлен асинхронно позже.
 *
 * Статусы:
 * - ACCEPTED: запрос принят в ring buffer и будет обработан (аналог HTTP 202 Accepted)
 * - ERROR: внутренняя ошибка сервера при приеме (buffer overflow, etc)
 * - DUPLICATE: дубликат запроса по idempotency key (уже обрабатывается)
 * - RATE_LIMITED: превышен лимит запросов (rate limiter)
 *
 * Бизнес-логика (REJECTED, INSUFFICIENT_FUNDS, etc) будет в асинхронном ответе.
 */
public record TransferResponse(ResponseStatus status) {

    public enum ResponseStatus {
        /**
         * Запрос принят в обработку и будет обработан асинхронно.
         * Клиент получит финальный результат позже через другой канал.
         * Аналог HTTP 202 Accepted.
         */
        ACCEPTED((byte) 0),

        /**
         * Внутренняя ошибка сервера при приеме запроса.
         * Например: переполнение ring buffer, ошибка записи в память.
         * Клиент может повторить запрос.
         * Аналог HTTP 500 Internal Server Error.
         */
        ERROR((byte) 1),

        /**
         * Дубликат запроса по idempotency key.
         * Оригинальный запрос с таким же idempotency key уже обрабатывается
         * или был обработан недавно. Клиент должен дождаться результата
         * оригинального запроса.
         * Аналог HTTP 409 Conflict.
         */
        DUPLICATE((byte) 2),

        /**
         * Превышен лимит запросов (rate limiting).
         * Клиент отправляет запросы слишком быстро и должен замедлиться.
         * Рекомендуется exponential backoff для повторных попыток.
         * Аналог HTTP 429 Too Many Requests.
         */
        RATE_LIMITED((byte) 3);

        private final byte code;

        ResponseStatus(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static ResponseStatus fromCode(byte code) {
            return switch (code) {
                case 0 -> ACCEPTED;
                case 1 -> ERROR;
                case 2 -> DUPLICATE;
                case 3 -> RATE_LIMITED;
                default -> throw new IllegalArgumentException("Unknown response code: " + code);
            };
        }
    }

    // Pre-created instances for performance (avoid allocations)
    public static final TransferResponse ACCEPTED = new TransferResponse(ResponseStatus.ACCEPTED);
    public static final TransferResponse ERROR = new TransferResponse(ResponseStatus.ERROR);
    public static final TransferResponse DUPLICATE = new TransferResponse(ResponseStatus.DUPLICATE);
    public static final TransferResponse RATE_LIMITED = new TransferResponse(ResponseStatus.RATE_LIMITED);
}