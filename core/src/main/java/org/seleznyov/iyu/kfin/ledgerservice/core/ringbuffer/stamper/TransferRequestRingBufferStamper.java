package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper;

import io.netty.buffer.ByteBuf;

import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.*;

/**
 * Stamper для записи transfer stamp из Netty ByteBuf в off-heap MemorySegment ring buffer.
 * Использует структуру из TransferStampConstants (без CRC32, только данные для обработки).
 *
 * Важно: ByteBuf должен содержать TransferStamp (результат после валидации CRC32 в декодере),
 * а не сырой TransferRequest с CRC32.
 */
public class TransferRequestRingBufferStamper implements RingBufferStamper {

    private final ByteBuf byteBuf;

    public TransferRequestRingBufferStamper(ByteBuf byteBuf) {
        this.byteBuf = byteBuf;
    }

    @Override
    public long stampRecordSize() {
        return TRANSFER_OPERATION_SIZE;
    }

    @Override
    public void setLongValue(long value) {
        throw new UnsupportedOperationException("Not supported for transfer request ring buffer stamper.");
    }

    @Override
    public void sourceOffset(long offset) {
        throw new UnsupportedOperationException("Not supported for transfer request ring buffer stamper.");
    }

    @Override
    public void sourceMemorySegment(MemorySegment sourceMemorySegment) {
        throw new UnsupportedOperationException("Not supported for transfer request ring buffer stamper.");
    }

    @Override
    public void stamp(MemorySegment memorySegment, long offset, long size, long walSequenceId, long snapshotSequenceId) {
        if (size < TRANSFER_OPERATION_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer: required " +
                TRANSFER_OPERATION_SIZE + ", available " + size);
        }

        // Читаем данные из ByteBuf и записываем в MemorySegment согласно TransferStamp offsets
        // ByteBuf должен содержать TransferStamp (БЕЗ CRC32) после валидации в декодере

        // STAMP_PROTOCOL_VERSION_OFFSET = 0
        int version = byteBuf.readIntLE();
        memorySegment.set(TRANSFER_OPERATION_VERSION_TYPE, offset + TRANSFER_OPERATION_VERSION_OFFSET, version);

        // STAMP_AMOUNT_OFFSET = 4
        long amount = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_AMOUNT_TYPE, offset + TRANSFER_OPERATION_AMOUNT_OFFSET, amount);

        // STAMP_DEBIT_ACCOUNT_ID_MSB/LSB
        long debitAccountMsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, offset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET, debitAccountMsb);

        long debitAccountLsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, offset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET, debitAccountLsb);

        // STAMP_CREDIT_ACCOUNT_ID_MSB/LSB
        long creditAccountMsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, offset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_MSB_OFFSET, creditAccountMsb);

        long creditAccountLsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_ACCOUNT_ID_TYPE, offset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_LSB_OFFSET, creditAccountLsb);

        // STAMP_CREATED_AT_OFFSET
        long createdAt = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_CREATED_AT_TYPE, offset + TRANSFER_OPERATION_CREATED_AT_OFFSET, createdAt);

        // STAMP_TRANSFER_ID_MSB/LSB
        long transferIdMsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_ID_TYPE, offset + TRANSFER_OPERATION_ID_MSB_OFFSET, transferIdMsb);

        long transferIdLsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_ID_TYPE, offset + TRANSFER_OPERATION_ID_LSB_OFFSET, transferIdLsb);

        // STAMP_IDEMPOTENCY_KEY_MSB/LSB
        long idempotencyKeyMsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE, offset + TRANSFER_OPERATION_IDEMPOTENCY_KEY_MSB_OFFSET, idempotencyKeyMsb);

        long idempotencyKeyLsb = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE, offset + TRANSFER_OPERATION_IDEMPOTENCY_KEY_LSB_OFFSET, idempotencyKeyLsb);

        // STAMP_CURRENCY_CODE_OFFSET
        long currencyCode = byteBuf.readLongLE();
        memorySegment.set(TRANSFER_OPERATION_CURRENCY_CODE_TYPE, offset + TRANSFER_OPERATION_CURRENCY_CODE_OFFSET, currencyCode);

        // Release ByteBuf after copying data
        byteBuf.release();
    }
}