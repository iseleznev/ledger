package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer;

import org.seleznyov.iyu.kfin.ledgerservice.core.model.EntryType;

import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.PartitionAmountOffsetConstants.*;

public class InterPartitionAmountsRingBufferDataTransformer implements RingBufferDataTransformer {

    private long accountIdMsd;
    private long accountIdLsd;
    private long amount;
    private EntryType entryType;

    public void accountIdMsd(long accountIdMsd) {
        this.accountIdMsd = accountIdMsd;
    }

    public void accountIdLsd(long accountIdLsd) {
        this.accountIdLsd = accountIdLsd;
    }

    public void amount(long amount) {
        this.amount = amount;
    }

    public void entryType(EntryType entryType) {
        this.entryType = entryType;
    }

    @Override
    public long transformData(MemorySegment sourceMemorySegment, MemorySegment targetMemorySegment, long sourceOffset, long targetOffset, long availableSize, long walSequenceId, long snapshotId) {
        if (availableSize < PARTITION_AMOUNT_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer to write record");
        }
        targetMemorySegment.set(
            PARTITION_AMOUNT_ACCOUNT_ID_SB_TYPE,
            targetOffset + PARTITION_AMOUNT_ACCOUNT_ID_MSB_OFFSET,
            accountIdMsd
        );

        targetMemorySegment.set(
            PARTITION_AMOUNT_ACCOUNT_ID_SB_TYPE,
            targetOffset + PARTITION_AMOUNT_ACCOUNT_ID_LSB_OFFSET,
            accountIdLsd
        );

        targetMemorySegment.set(
            PARTITION_AMOUNT_AMOUNT_TYPE,
            targetOffset + PARTITION_AMOUNT_AMOUNT_OFFSET,
            EntryType.CREDIT.equals(entryType) ? amount : -amount
        );

        return PARTITION_AMOUNT_SIZE;
    }

    @Override
    public int sourceRecordSize() {
        return 16;
    }

    @Override
    public int targetRecordSize() {
        return PARTITION_AMOUNT_SIZE;
    }
}
