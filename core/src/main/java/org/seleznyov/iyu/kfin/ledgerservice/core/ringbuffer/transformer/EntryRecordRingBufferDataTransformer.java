package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.LENGTH_TYPE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.model.EntryType.CREDIT;
import static org.seleznyov.iyu.kfin.ledgerservice.core.model.EntryType.DEBIT;
import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.Uuid7Utils.nextUuid7;

public class EntryRecordRingBufferDataTransformer implements RingBufferDataTransformer {

    private long debitAccountEntryRecordOrdinal;
    private long creditAccountEntryRecordOrdinal;
    private UUID debitEntryRecordId;
    private UUID creditEntryRecordId;

    @Override
    public long transformData(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset, long availableSize, long walSequenceId, long snapshotId) {
        if (availableSize < POSTGRES_ENTRY_RECORD_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer to stamp entry record");
        }
        transformEntryRecord(
            sourceMemorySegment,
            targetMemorySegment,
            sourceOffset,
            targetOffset,
            sourceMemorySegment.get(ValueLayout.JAVA_LONG, sourceOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET),
            sourceMemorySegment.get(ValueLayout.JAVA_LONG, sourceOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET),
            DEBIT.shortFromEntryType(),
            debitAccountEntryRecordOrdinal,
            debitEntryRecordId
        );
        transformEntryRecord(
            sourceMemorySegment,
            targetMemorySegment,
            sourceOffset,
            targetOffset + targetRecordSize(),
            sourceMemorySegment.get(ValueLayout.JAVA_LONG, sourceOffset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_MSB_OFFSET),
            sourceMemorySegment.get(ValueLayout.JAVA_LONG, sourceOffset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_LSB_OFFSET),
            CREDIT.shortFromEntryType(),
            creditAccountEntryRecordOrdinal,
            creditEntryRecordId
        );
        return targetRecordSize();
    }

    @Override
    public int sourceRecordSize() {
        return TRANSFER_OPERATION_SIZE;
    }

    @Override
    public int targetRecordSize() {
        return POSTGRES_ENTRY_RECORD_SIZE;
    }

    public void creditAccountEntryRecordOrdinal(long creditAccountEntryRecordOrdinal) {
        this.creditAccountEntryRecordOrdinal = creditAccountEntryRecordOrdinal;
    }

    public void debitAccountEntryRecordOrdinal(long debitAccountEntryRecordOrdinal) {
        this.debitAccountEntryRecordOrdinal = debitAccountEntryRecordOrdinal;
    }

    public void creditEntryRecordId(UUID creditEntryRecordId) {
        this.creditEntryRecordId = creditEntryRecordId;
    }

    public void debitEntryRecordId(UUID debitEntryRecordId) {
        this.debitEntryRecordId = debitEntryRecordId;
    }

    private void transformEntryRecord(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset, long accountIdMsb, long accountIdLsb, short entryType, long ordinal, UUID entryRecordId) {
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + AMOUNT_LENGTH_OFFSET, (short) AMOUNT_TYPE.byteSize());
        targetMemorySegment.set(
            AMOUNT_TYPE, targetOffset + AMOUNT_OFFSET,
            sourceMemorySegment.get(TRANSFER_OPERATION_AMOUNT_TYPE, sourceOffset + TRANSFER_OPERATION_AMOUNT_OFFSET)
        );
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + ENTRY_TYPE_LENGTH_OFFSET, (short) ENTRY_TYPE_TYPE.byteSize());
        targetMemorySegment.set(
            ENTRY_TYPE_TYPE,
            targetOffset + ENTRY_TYPE_OFFSET,
            entryType
        );

        final long entryRecordIdMsb = entryRecordId.getMostSignificantBits();
        final long entryRecordIdLsb = entryRecordId.getLeastSignificantBits();

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + ENTRY_RECORD_ID_LENGTH_OFFSET, (short) (ENTRY_RECORD_ID_SB_TYPE.byteSize() << 1));
        targetMemorySegment.set(
            ENTRY_RECORD_ID_SB_TYPE,
            targetOffset + ENTRY_RECORD_ID_MSB_OFFSET,
            entryRecordIdMsb
        );
        targetMemorySegment.set(
            ENTRY_RECORD_ID_SB_TYPE,
            targetOffset + ENTRY_RECORD_ID_LSB_OFFSET,
            entryRecordIdLsb
        );

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + CREATED_AT_LENGTH_OFFSET, (short) CREATED_AT_TYPE.byteSize());
        targetMemorySegment.set(
            CREATED_AT_TYPE,
            targetOffset + CREATED_AT_OFFSET,
            sourceMemorySegment.get(TRANSFER_OPERATION_CREATED_AT_TYPE, sourceOffset + TRANSFER_OPERATION_CREATED_AT_OFFSET)
        );

        final long operationDay = LocalDateTime.now().toInstant(ZoneOffset.UTC).truncatedTo(ChronoUnit.DAYS).toEpochMilli();

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + OPERATION_DAY_LENGTH_OFFSET, (short) OPERATION_DAY_TYPE.byteSize());
        targetMemorySegment.set(
            OPERATION_DAY_TYPE,
            targetOffset + OPERATION_DAY_OFFSET,
            operationDay
        );

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + ACCOUNT_ID_LENGTH_OFFSET, (short) (ACCOUNT_ID_TYPE.byteSize() << 1));
        targetMemorySegment.set(
            ACCOUNT_ID_TYPE,
            targetOffset + ACCOUNT_ID_MSB_OFFSET,
            accountIdMsb
        );
        targetMemorySegment.set(
            ACCOUNT_ID_TYPE,
            targetOffset + ACCOUNT_ID_LSB_OFFSET,
            accountIdLsb
        );

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + ENTRY_RECORD_TRANSFER_ID_LENGTH_OFFSET, (short) (ENTRY_RECORD_TRANSFER_ID_TYPE.byteSize() << 1));
        targetMemorySegment.set(
            ENTRY_RECORD_TRANSFER_ID_TYPE,
            targetOffset + EntryRecordOffsetConstants.ENTRY_RECORD_TRANSFER_ID_MSB_OFFSET,
            sourceMemorySegment.get(TRANSFER_OPERATION_ID_TYPE, sourceOffset + TRANSFER_OPERATION_ID_MSB_OFFSET)
        );
        targetMemorySegment.set(
            ENTRY_RECORD_TRANSFER_ID_TYPE,
            targetOffset + EntryRecordOffsetConstants.ENTRY_RECORD_TRANSFER_ID_LSB_OFFSET,
            sourceMemorySegment.get(TRANSFER_OPERATION_ID_TYPE, sourceOffset + TRANSFER_OPERATION_ID_LSB_OFFSET)
        );

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + IDEMPOTENCY_KEY_LENGTH_OFFSET, (short) (IDEMPOTENCY_KEY_TYPE.byteSize() << 1));
        targetMemorySegment.set(
            IDEMPOTENCY_KEY_TYPE,
            targetOffset + IDEMPOTENCY_KEY_MSB_OFFSET,
            sourceMemorySegment.get(TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE, sourceOffset + TRANSFER_OPERATION_IDEMPOTENCY_KEY_MSB_OFFSET)
        );
        targetMemorySegment.set(
            IDEMPOTENCY_KEY_TYPE,
            targetOffset + IDEMPOTENCY_KEY_LSB_OFFSET,
            sourceMemorySegment.get(TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE, sourceOffset + TRANSFER_OPERATION_IDEMPOTENCY_KEY_LSB_OFFSET)
        );

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + ORDINAL_LENGTH_OFFSET, (short) CURRENCY_CODE_TYPE.byteSize());
        targetMemorySegment.set(CURRENCY_CODE_TYPE, targetOffset + ORDINAL_OFFSET, ordinal);

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + ORDINAL_LENGTH_OFFSET, (short) ORDINAL_TYPE.byteSize());
        targetMemorySegment.set(ORDINAL_TYPE, targetOffset + ORDINAL_OFFSET, ordinal);
    }
}
