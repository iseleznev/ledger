package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import io.netty.buffer.ByteBuf;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;

import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.*;

/**
 * Stamper для записи transfer stamp из Netty ByteBuf в off-heap MemorySegment ring buffer.
 * Использует структуру из TransferStampConstants (без CRC32, только данные для обработки).
 *
 * Важно: ByteBuf должен содержать TransferStamp (результат после валидации CRC32 в декодере),
 * а не сырой TransferRequest с CRC32.
 */
public class TransferRequestRingBufferDataTransformer implements RingBufferDataTransformer {

    private ByteBuf byteBuf;

    public TransferRequestRingBufferDataTransformer(ByteBuf byteBuf) {
        this.byteBuf = byteBuf;
    }

    @Override
    public long transformData(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset, long availableSize, long walSequenceId, long snapshotId) {
        if (availableSize < TRANSFER_OPERATION_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer: required " +
                TRANSFER_OPERATION_SIZE + ", available " + availableSize);
        }

        // Читаем данные из ByteBuf и записываем в MemorySegment согласно TransferStamp offsets
        // ByteBuf должен содержать TransferStamp (БЕЗ CRC32) после валидации в декодере

        // STAMP_PROTOCOL_VERSION_OFFSET = 0
        int version = byteBuf.readIntLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_VERSION_TYPE, targetOffset + TRANSFER_OPERATION_VERSION_OFFSET, version);

        // STAMP_AMOUNT_OFFSET = 4
        long amount = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_AMOUNT_TYPE, targetOffset + TRANSFER_OPERATION_AMOUNT_OFFSET, amount);

        // STAMP_DEBIT_ACCOUNT_ID_MSB/LSB
        long debitAccountMsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, targetOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET, debitAccountMsb);

        long debitAccountLsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, targetOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET, debitAccountLsb);

        // STAMP_CREDIT_ACCOUNT_ID_MSB/LSB
        long creditAccountMsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, targetOffset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_MSB_OFFSET, creditAccountMsb);

        long creditAccountLsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, targetOffset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_LSB_OFFSET, creditAccountLsb);

        // STAMP_CREATED_AT_OFFSET
        long createdAt = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_CREATED_AT_TYPE, targetOffset + TRANSFER_OPERATION_CREATED_AT_OFFSET, createdAt);

        // STAMP_TRANSFER_ID_MSB/LSB
        long transferIdMsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_ID_TYPE, targetOffset + TRANSFER_OPERATION_ID_MSB_OFFSET, transferIdMsb);

        long transferIdLsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_ID_TYPE, targetOffset + TRANSFER_OPERATION_ID_LSB_OFFSET, transferIdLsb);

        // STAMP_IDEMPOTENCY_KEY_MSB/LSB
        long idempotencyKeyMsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE, targetOffset + TRANSFER_OPERATION_IDEMPOTENCY_KEY_MSB_OFFSET, idempotencyKeyMsb);

        long idempotencyKeyLsb = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE, targetOffset + TRANSFER_OPERATION_IDEMPOTENCY_KEY_LSB_OFFSET, idempotencyKeyLsb);

        // STAMP_CURRENCY_CODE_OFFSET
        long currencyCode = byteBuf.readLongLE();
        sourceMemorySegment.set(TRANSFER_OPERATION_CURRENCY_CODE_TYPE, targetOffset + TRANSFER_OPERATION_CURRENCY_CODE_OFFSET, currencyCode);

        // Release ByteBuf after copying data
        byteBuf.release();

        return TRANSFER_OPERATION_SIZE;
    }

    @Override
    public int sourceRecordSize() {
        return 0;
    }

    @Override
    public int targetRecordSize() {
        return TRANSFER_OPERATION_SIZE;
    }

    public TransferRequestRingBufferDataTransformer configureByteBuf(ByteBuf byteBuf) {
        this.byteBuf = byteBuf;
        return this;
    }
}