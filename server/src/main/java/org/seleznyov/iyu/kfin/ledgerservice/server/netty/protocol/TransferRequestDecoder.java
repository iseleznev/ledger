package org.seleznyov.iyu.kfin.ledgerservice.server.netty.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.zip.CRC32;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferRequestConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.*;

/**
 * Декодер бинарного протокола для transfer запросов.
 *
 * Выполняет следующие шаги:
 * 1. Читает TransferRequest с сети (с CRC32)
 * 2. Проверяет версию протокола
 * 3. Валидирует CRC32 checksum
 * 4. Конвертирует в TransferStamp (без CRC) для ring buffer
 *
 * Это разделение позволяет:
 * - Валидировать данные ДО попадания в ring buffer
 * - Хранить в ring buffer только необходимые данные
 * - Добавлять network-specific поля в будущем без изменения ring buffer
 */
public class TransferRequestDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(TransferRequestDecoder.class);

    // Thread-local CRC32 для производительности (избегаем аллокаций)
    private static final ThreadLocal<CRC32> CRC_32 = ThreadLocal.withInitial(CRC32::new);

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        // Проверяем, достаточно ли данных для чтения полного сообщения
        if (in.readableBytes() < TRANSFER_REQUEST_SIZE) {
            return; // Ждем больше данных
        }

        // Сохраняем текущую позицию для возможного rollback
        int readerIndex = in.readerIndex();

        // 1. Проверяем версию протокола (peek, не читаем)
        int version = in.getIntLE(readerIndex + TRANSFER_REQUEST_PROTOCOL_VERSION_OFFSET);

        if (version != PROTOCOL_VERSION) {
            log.error("Unsupported protocol version: {}. Expected: {}. Closing connection.",
                version, PROTOCOL_VERSION);
            ctx.close();
            return;
        }

        // 2. Читаем CRC32 из запроса
        int receivedCrc = in.getIntLE(readerIndex + TRANSFER_REQUEST_CRC32_OFFSET);

        // 3. Вычисляем CRC32 для данных (всё кроме самого CRC32)
        int calculatedCrc = calculateCrc32(in, readerIndex, TRANSFER_REQUEST_CRC_DATA_SIZE);

        // 4. Валидируем CRC32
        if (receivedCrc != calculatedCrc) {
            log.error("CRC32 validation failed. Received: 0x{}, Calculated: 0x{}. Closing connection.",
                Integer.toHexString(receivedCrc), Integer.toHexString(calculatedCrc));
            ctx.close();
            return;
        }

        // 5. CRC валиден - конвертируем TransferRequest → TransferStamp
        //    Копируем все поля КРОМЕ CRC32
        ByteBuf transferStamp = ctx.alloc().buffer(TRANSFER_OPERATION_SIZE);

        try {
            // Копируем версию протокола
            transferStamp.writeIntLE(version);

            // Копируем все остальные поля (без CRC32)
            // От AMOUNT до CURRENCY_CODE
            in.readerIndex(readerIndex + TRANSFER_REQUEST_AMOUNT_OFFSET);
            transferStamp.writeBytes(in, TRANSFER_REQUEST_CRC32_OFFSET - TRANSFER_REQUEST_AMOUNT_OFFSET);

            // Заполняем padding до cache line boundary
            while (transferStamp.writableBytes() > 0) {
                transferStamp.writeByte(0);
            }

            // Пропускаем остаток REQUEST_SIZE (включая CRC и padding)
            in.readerIndex(readerIndex + TRANSFER_REQUEST_SIZE);

            // Добавляем готовый TransferStamp в output
            out.add(transferStamp);

        } catch (Exception e) {
            transferStamp.release(); // Освобождаем буфер при ошибке
            log.error("Error converting TransferRequest to TransferStamp", e);
            ctx.close();
        }
    }

    /**
     * Вычисляет CRC32 для данных в ByteBuf.
     *
     * @param buf ByteBuf с данными
     * @param offset начальная позиция
     * @param length количество байт для проверки
     * @return CRC32 checksum
     */
    private int calculateCrc32(ByteBuf buf, int offset, int length) {
        CRC32 crc = CRC_32.get();
        crc.reset();

        // Используем direct access для производительности
        if (buf.hasArray()) {
            // Heap buffer - direct array access
            byte[] array = buf.array();
            int arrayOffset = buf.arrayOffset() + offset;
            crc.update(array, arrayOffset, length);
        } else {
            // Direct buffer - copy to temporary array
            byte[] temp = new byte[length];
            buf.getBytes(offset, temp);
            crc.update(temp);
        }

        return (int) crc.getValue();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Error decoding transfer request", cause);
        ctx.close();
    }
}
