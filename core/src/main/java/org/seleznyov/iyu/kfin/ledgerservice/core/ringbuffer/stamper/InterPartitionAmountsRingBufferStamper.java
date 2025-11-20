package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper;

import org.seleznyov.iyu.kfin.ledgerservice.core.model.EntryType;

import java.lang.foreign.MemorySegment;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommitConfirmOffsetConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.PartitionAmountOffsetConstants.*;

public class InterPartitionAmountsRingBufferStamper implements RingBufferStamper {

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
    public void stamp(MemorySegment memorySegment, long stampOffset, long availableSize, long walSequenceId, long stateSequenceId) {
        if (availableSize < POSTGRES_ENTRY_RECORD_SIZE) {
            throw new IllegalArgumentException("Not enough space in ring buffer to stamp entry record");
        }
        memorySegment.set(
            PARTITION_AMOUNT_ACCOUNT_ID_SB_TYPE,
            stampOffset + PARTITION_AMOUNT_ACCOUNT_ID_MSB_OFFSET,
            accountIdMsd
        );

        memorySegment.set(
            PARTITION_AMOUNT_ACCOUNT_ID_SB_TYPE,
            stampOffset + PARTITION_AMOUNT_ACCOUNT_ID_LSB_OFFSET,
            accountIdLsd
        );

        memorySegment.set(
            PARTITION_AMOUNT_AMOUNT_TYPE,
            stampOffset + PARTITION_AMOUNT_AMOUNT_OFFSET,
            EntryType.CREDIT.equals(entryType) ? amount : amount
        );
    }

    @Override
    public long stampRecordSize() {
        return COMMIT_CONFIRM_SIZE;
    }

    @Override
    public void setLongValue(long value) {
        throw new UnsupportedOperationException("Not supported for inter partition amounts ring buffer stamper.");
    }

    @Override
    public void sourceOffset(long offset) {
        throw new UnsupportedOperationException("Not supported for inter partition amounts ring buffer stamper.");
    }

    @Override
    public void sourceMemorySegment(MemorySegment sourceMemorySegment) {
        throw new UnsupportedOperationException("Not supported for inter partition amounts ring buffer stamper.");
    }
}
