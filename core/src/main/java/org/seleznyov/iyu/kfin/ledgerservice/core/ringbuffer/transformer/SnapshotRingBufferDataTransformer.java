package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import java.lang.foreign.MemorySegment;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.AccountPartitionHashTableConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.LENGTH_TYPE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.SnapshotOffsetConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.SnapshotOffsetConstants.SNAPSHOT_ENTRY_RECORD_ID_MSB_OFFSET;
import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.Uuid7Utils.nextUuid7;

public class SnapshotRingBufferDataTransformer implements RingBufferDataTransformer {

    @Override
    public long transformData(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset, long availableSize, long walSequenceId, long snapshotId) {
        if (availableSize < POSTGRES_SNAPSHOT_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer to stamp snapshot");
        }
        transformSnapshot(sourceMemorySegment, targetMemorySegment, sourceOffset, targetOffset);
        return targetRecordSize();
    }

    @Override
    public int sourceRecordSize() {
        return HASH_TABLE_ENTRY_SIZE;
    }

    @Override
    public int targetRecordSize() {
        return POSTGRES_SNAPSHOT_SIZE;
    }

    private void transformSnapshot(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset) {
        // SNAPSHOT_BALANCE
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_BALANCE_LENGTH_OFFSET, (short) SNAPSHOT_BALANCE_TYPE.byteSize());
        targetMemorySegment.set(
            SNAPSHOT_BALANCE_TYPE, targetOffset + SNAPSHOT_BALANCE_OFFSET,
            sourceMemorySegment.get(HASH_TABLE_ACCOUNT_BALANCE_TYPE, sourceOffset + HASH_TABLE_ACCOUNT_BALANCE_OFFSET)
        );

        final UUID snapshotId = nextUuid7();
        // SNAPSHOT_ID
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_ID_LENGTH_OFFSET, (short) (SNAPSHOT_ID_SB_TYPE.byteSize() * 2));
        targetMemorySegment.set(SNAPSHOT_ID_SB_TYPE, targetOffset + SNAPSHOT_ID_MSB_OFFSET, snapshotId.getMostSignificantBits());
        targetMemorySegment.set(SNAPSHOT_ID_SB_TYPE, targetOffset + SNAPSHOT_ID_LSB_OFFSET, snapshotId.getLeastSignificantBits());

        // SNAPSHOT_CREATED_AT
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_CREATED_AT_LENGTH_OFFSET, (short) SNAPSHOT_CREATED_AT_TYPE.byteSize());
        targetMemorySegment.set(SNAPSHOT_CREATED_AT_TYPE, targetOffset + SNAPSHOT_CREATED_AT_OFFSET, LocalDateTime.now().toInstant(ZoneOffset.UTC).toEpochMilli());

        // SNAPSHOT_OPERATION_DAY
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_OPERATION_DAY_LENGTH_OFFSET, (short) SNAPSHOT_OPERATION_DAY_TYPE.byteSize());
        targetMemorySegment.set(SNAPSHOT_OPERATION_DAY_TYPE, targetOffset + SNAPSHOT_OPERATION_DAY_OFFSET, 0L); //TODO: determine operation day source

        // SNAPSHOT_ACCOUNT_ID
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_ACCOUNT_ID_LENGTH_OFFSET, (short) (SNAPSHOT_ACCOUNT_ID_TYPE.byteSize() * 2));
        targetMemorySegment.set(
            SNAPSHOT_ACCOUNT_ID_TYPE, targetOffset + SNAPSHOT_ACCOUNT_ID_MSB_OFFSET,
            sourceMemorySegment.get(HASH_TABLE_ACCOUNT_ID_TYPE, sourceOffset + HASH_TABLE_ACCOUNT_ID_MSB_OFFSET)
        );
        targetMemorySegment.set(
            SNAPSHOT_ACCOUNT_ID_TYPE, targetOffset + SNAPSHOT_ACCOUNT_ID_LSB_OFFSET,
            sourceMemorySegment.get(HASH_TABLE_ACCOUNT_ID_TYPE, sourceOffset + HASH_TABLE_ACCOUNT_ID_LSB_OFFSET)
        );

        // SNAPSHOT_CURRENCY_CODE
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_CURRENCY_CODE_LENGTH_OFFSET, (short) SNAPSHOT_CURRENCY_CODE_TYPE.byteSize());
        targetMemorySegment.set(SNAPSHOT_CURRENCY_CODE_TYPE, targetOffset + SNAPSHOT_CURRENCY_CODE_OFFSET, 0L); //TODO: determine currency code source

        // SNAPSHOT_ORDINAL
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_ORDINAL_LENGTH_OFFSET, (short) SNAPSHOT_ORDINAL_TYPE.byteSize());
        targetMemorySegment.set(
            SNAPSHOT_ORDINAL_TYPE, targetOffset + SNAPSHOT_ORDINAL_OFFSET,
            sourceMemorySegment.get(HASH_TABLE_ORDINAL_TYPE, sourceOffset + HASH_TABLE_ORDINAL_OFFSET)
        );

        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_ENTRY_RECORD_ID_MSB_OFFSET, (short) SNAPSHOT_ENTRY_RECORD_ID_TYPE.byteSize());
        targetMemorySegment.set(SNAPSHOT_ENTRY_RECORD_ID_TYPE, targetOffset + SNAPSHOT_ENTRY_RECORD_ID_MSB_OFFSET, sourceOffset + HASH_TABLE_ACCOUNT_ORDINAL_OFFSET);
        targetMemorySegment.set(SNAPSHOT_ENTRY_RECORD_ID_TYPE, targetOffset + SNAPSHOT_ENTRY_RECORD_ID_LSB_OFFSET, snapshotId.getLeastSignificantBits());

        // SNAPSHOT_ENTRY_RECORD_ORDINAL
        targetMemorySegment.set(LENGTH_TYPE, targetOffset + SNAPSHOT_ENTRY_RECORD_ORDINAL_LENGTH_OFFSET, (short) SNAPSHOT_ENTRY_RECORD_ORDINAL_TYPE.byteSize());
        targetMemorySegment.set(SNAPSHOT_ENTRY_RECORD_ORDINAL_TYPE, targetOffset + SNAPSHOT_ENTRY_RECORD_ORDINAL_OFFSET, sourceOffset + HASH_TABLE_ACCOUNT_ORDINAL_OFFSET);
    }
}
