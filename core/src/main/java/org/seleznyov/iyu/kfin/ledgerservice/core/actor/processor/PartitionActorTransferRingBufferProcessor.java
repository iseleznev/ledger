package org.seleznyov.iyu.kfin.ledgerservice.core.actor.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.AccountPartitionHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SimpleSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.EntryRecordRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.SnapshotRingBufferStamper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.UUID;
import java.util.concurrent.locks.LockSupport;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.model.EntryType.CREDIT;
import static org.seleznyov.iyu.kfin.ledgerservice.core.model.EntryType.DEBIT;
import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.OrdinalUtils.nextTimestampBasedOrdinal;
import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils.partitionNumber;

public class PartitionActorTransferRingBufferProcessor implements RingBufferProcessor {

    private static final Logger log = LoggerFactory.getLogger(PartitionActorTransferRingBufferProcessor.class);


    private final EntryRecordRingBufferStamper entryRecordStamper;
    private final SnapshotRingBufferStamper snapshotStamper;
    private final SWSRRingBufferHandler entryRecordRingBufferHandler;
    private final SWSRRingBufferHandler snapshotRingBufferHandler;
    private final AccountPartitionHashTable accountsPartitionHashTable;
    private final LedgerConfiguration ledgerConfiguration;
    private final int actorPartitionNumber;

    public PartitionActorTransferRingBufferProcessor(
        AccountPartitionHashTable accountPartitionHashTable,
        SWSRRingBufferHandler entryRecordRingBufferHandler,
        SWSRRingBufferHandler snapshotRingBufferHandler,
        int actorPartitionNumber,
        LedgerConfiguration ledgerConfiguration
    ) {
        this.entryRecordRingBufferHandler = entryRecordRingBufferHandler;
        this.entryRecordStamper = new EntryRecordRingBufferStamper(this.entryRecordRingBufferHandler);
        this.snapshotStamper = new SnapshotRingBufferStamper(accountPartitionHashTable);
        this.accountsPartitionHashTable = accountPartitionHashTable;
        this.snapshotRingBufferHandler = snapshotRingBufferHandler;
        this.actorPartitionNumber = actorPartitionNumber;
        this.ledgerConfiguration = ledgerConfiguration;
    }

    @Override
    public long processOffset() {
        return 0;
    }

    @Override
    public int beforeBatchOperationGap() {
        return 0;
    }

    @Override
    public long process(MemorySegment memorySegment, long processOffset, long processSize, long walSequenceId, long stateSequenceId) {
        long recordsLeft = processSize / TRANSFER_OPERATION_SIZE;
        final long availableSize = recordsLeft * TRANSFER_OPERATION_SIZE;

        while (recordsLeft > 0) {
            final UUID creditAccount = new UUID(
                memorySegment.get(ValueLayout.JAVA_LONG, processOffset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_MSB_OFFSET),
                memorySegment.get(ValueLayout.JAVA_LONG, processOffset + TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_LSB_OFFSET)
            );
            final UUID debitAccount = new UUID(
                memorySegment.get(ValueLayout.JAVA_LONG, processOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET),
                memorySegment.get(ValueLayout.JAVA_LONG, processOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET)
            );
            final long amount = memorySegment.get(ValueLayout.JAVA_LONG, processOffset + TRANSFER_OPERATION_AMOUNT_OFFSET);
            long homeAccountTableOffset = 0;
            final int debitAccountPartitionNumber = partitionNumber(debitAccount, ledgerConfiguration.accountsPartitionsCount());
            int homeEntryType = DEBIT.shortFromEntryType();
            if (debitAccountPartitionNumber == actorPartitionNumber) {
                homeAccountTableOffset = accountsPartitionHashTable.getOffset(debitAccount);
                if (homeAccountTableOffset < 0) {
                    //TODO: загрузить аккаунт из WAL или из базы, если включена ленивая загрузка
                    // в противном случае сразу считаем, что это аккаунт из другой партиции или другого экземпляра приложения
                    //TODO: вставляем в таблицу только в случае, если точно знаем, что этот аккаунт должен быть в этой партиции
                    // и в этом экземпляре приложения
                    homeAccountTableOffset = accountsPartitionHashTable.put(debitAccount, 0, 0, 0);
                }
            }
            long homeCandidateAccountTableOffset = 0;
            final int creditAccountPartitionId = partitionNumber(creditAccount, ledgerConfiguration.accountsPartitionsCount());
            if (creditAccountPartitionId == actorPartitionNumber) {
                homeCandidateAccountTableOffset = accountsPartitionHashTable.getOffset(creditAccount);
                if (homeCandidateAccountTableOffset < 0) {
                    //TODO: загрузить аккаунт из WAL или из базы, если включена ленивая загрузка
                    // в противном случае сразу считаем, что это аккаунт из другой партиции или другого экземпляра приложения
                    //TODO: вставляем в таблицу только в случае, если точно знаем, что этот аккаунт должен быть в этой партиции
                    // и в этом экземпляре приложения
                    homeCandidateAccountTableOffset = accountsPartitionHashTable.put(creditAccount, 0, 0, 0);
                }
            }
            if (homeAccountTableOffset >= 0 || homeCandidateAccountTableOffset >= 0) {
                final short homeAccountRate = homeAccountTableOffset >= 0
                    ? accountsPartitionHashTable.getAccountRate(homeAccountTableOffset)
                    : -1;
                final short homeCandidateAccountRate = homeCandidateAccountTableOffset >= 0
                    ? accountsPartitionHashTable.getAccountRate(homeCandidateAccountTableOffset)
                    : -1;
                if (homeCandidateAccountRate > homeAccountRate) {
                    homeAccountTableOffset = homeCandidateAccountTableOffset;
                    homeEntryType = CREDIT.shortFromEntryType();
                }
            }
            final long nextCurrentOrdinalOffset = accountsPartitionHashTable.currentTableOrdinalForward();
            accountsPartitionHashTable.ordinalForward(homeAccountTableOffset);
            accountsPartitionHashTable.increaseBalance(homeAccountTableOffset, amount);
            final long updatedCount = accountsPartitionHashTable.increaseCount(homeAccountTableOffset);
            accountsPartitionHashTable.increaseStagedAmount(homeAccountTableOffset, amount);
            accountsPartitionHashTable.updateAccountTableCurrentOrdinal(homeAccountTableOffset, nextCurrentOrdinalOffset);
            if (homeEntryType == DEBIT.shortFromEntryType()) {
                entryRecordStamper.debitAccountEntryRecordOrdinal(
                    accountsPartitionHashTable.ordinalForward(homeAccountTableOffset)
                );
                if (homeCandidateAccountTableOffset >= 0) {
                    entryRecordStamper.creditAccountEntryRecordOrdinal(
                        accountsPartitionHashTable.ordinalForward(homeCandidateAccountTableOffset)
                    );
                }
            } else {
                entryRecordStamper.creditAccountEntryRecordOrdinal(
                    accountsPartitionHashTable.ordinalForward(homeAccountTableOffset)
                );
                if (homeCandidateAccountTableOffset >= 0) {
                    entryRecordStamper.debitAccountEntryRecordOrdinal(
                        accountsPartitionHashTable.ordinalForward(homeCandidateAccountTableOffset)
                    );
                }
            }
            entryRecordStamper.transactionOffset(processOffset);
//                snapshotStamper.accountOffset(offset);
            //WAL sequence Id нужно генерировать раз в интервал с датой и временем в левой части
            walSequenceId = nextTimestampBasedOrdinal(walSequenceId);
            final boolean walStamped = entryRecordRingBufferHandler.tryStampForward(entryRecordStamper, walSequenceId, accountsPartitionHashTable.currentTableOrdinal(), ledgerConfiguration.ringBuffer().wal().writeAttempts());
            if (!walStamped) {
                log.error("Failed to stamp entry record to WAL ring buffer due {} attempts", ledgerConfiguration.ringBuffer().wal().writeAttempts());
                int attempts = 0;
                boolean stamped = false;
                while (!stamped && attempts < ledgerConfiguration.ringBuffer().actorTransferOperations().writeAttempts()) {
                    stamped = entryRecordRingBufferHandler.tryStampForward(entryRecordStamper, walSequenceId, accountsPartitionHashTable.currentTableOrdinal(), ledgerConfiguration.ringBuffer().wal().writeAttempts());
                    LockSupport.parkNanos(100_000_000L);
                    attempts++;
                }
                if (!stamped) {
                    throw new IllegalStateException(String.format("Failed to stamp entry record to WAL ring buffer after %d attempts", ledgerConfiguration.ringBuffer().actorTransferOperations().writeAttempts()));
                }
            }

            final long lastSnapshotCount = accountsPartitionHashTable.lastSnapshotCount(homeAccountTableOffset);
            final long lastSnapshotNanos = accountsPartitionHashTable.lastSnapshotNanos(homeAccountTableOffset);
            final long nanos = System.nanoTime();
            if (nanos - lastSnapshotNanos >= ledgerConfiguration.snapshot().minSnapshotIntervalMs() * 1_000_000L
                || updatedCount - lastSnapshotCount >= ledgerConfiguration.snapshot().minRecordsCount()
            ) {
                final boolean stamped = snapshotRingBufferHandler.tryStampForward(snapshotStamper, walSequenceId, accountsPartitionHashTable.currentTableOrdinal(), ledgerConfiguration.ringBuffer().snapshots().writeAttempts());
                if (!stamped) {
                    log.warn("Failed to stamp snapshot record to snapshot ring buffer due {} attempts", ledgerConfiguration.ringBuffer().snapshots().writeAttempts());
                } else {
                    accountsPartitionHashTable.lastSnapshotCount(homeAccountTableOffset, updatedCount);
                    accountsPartitionHashTable.lastSnapshotNanos(homeAccountTableOffset, nanos);
                }
            }

            recordsLeft--;
        }
        return availableSize;
    }
}
