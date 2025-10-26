package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.MemorySegment;
import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferOperationConstants.*;

/**
 * Процессор для маршрутизации transfer stamps из MWSR buffer в SWSR buffers по партициям.
 * Читает debit account ID и определяет партицию через PartitionUtils.partitionNumber().
 *
 * Работает с TransferStamp (БЕЗ CRC32) - данные уже прошли валидацию в декодере.
 */
public class PartitionRoutingRingBufferProcessor implements RingBufferProcessor {

    private static final Logger log = LoggerFactory.getLogger(PartitionRoutingRingBufferProcessor.class);

    private final SWSRRingBufferHandler[] partitionBuffers;
    private final int totalPartitions;
    private final int maxStampAttempts;

    public PartitionRoutingRingBufferProcessor(
        SWSRRingBufferHandler[] partitionBuffers,
        int totalPartitions,
        int maxStampAttempts
    ) {
        this.partitionBuffers = partitionBuffers;
        this.totalPartitions = totalPartitions;
        this.maxStampAttempts = maxStampAttempts;
    }

    @Override
    public long process(MemorySegment memorySegment, long offset, long size, long walSequenceId, long snapshotSequenceId) {
        if (size < TRANSFER_OPERATION_SIZE) {
            return 0; // Недостаточно данных для обработки
        }

        long processedSize = 0;

        // Обрабатываем записи пока есть полные записи
        while (processedSize + TRANSFER_OPERATION_SIZE <= size) {
            long currentOffset = offset + processedSize;

            // Читаем debit account ID для определения партиции
            long debitAccountMsb = memorySegment.get(TRANSFER_OPERATION_ACCOUNT_ID_TYPE,
                currentOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET);
            long debitAccountLsb = memorySegment.get(TRANSFER_OPERATION_ACCOUNT_ID_TYPE,
                currentOffset + TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET);

            UUID debitAccountId = new UUID(debitAccountMsb, debitAccountLsb);

            // Определяем номер партиции
            int partitionNumber = PartitionUtils.partitionNumber(debitAccountId, totalPartitions);

            // Получаем SWSR buffer для этой партиции
            SWSRRingBufferHandler partitionBuffer = partitionBuffers[partitionNumber];

            // Создаем stamper для копирования данных в partition buffer
            MemorySegmentCopyStamper stamper = new MemorySegmentCopyStamper(
                memorySegment,
                currentOffset,
                TRANSFER_OPERATION_SIZE
            );

            // Пытаемся записать в SWSR buffer партиции
            boolean success = partitionBuffer.tryStampForward(stamper, walSequenceId, snapshotSequenceId, maxStampAttempts);

            if (!success) {
                log.warn("Failed to stamp transfer to partition {} after {} attempts, will retry later",
                    partitionNumber, maxStampAttempts);
                // Не удалось записать - прекращаем обработку, вернемся позже
                break;
            }

            processedSize += TRANSFER_OPERATION_SIZE;
        }

        return processedSize;
    }

    /**
     * Stamper для копирования данных из одного MemorySegment в другой
     */
    private static class MemorySegmentCopyStamper implements org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper {

        private final MemorySegment sourceSegment;
        private final long sourceOffset;
        private final long copySize;

        public MemorySegmentCopyStamper(MemorySegment sourceSegment, long sourceOffset, long copySize) {
            this.sourceSegment = sourceSegment;
            this.sourceOffset = sourceOffset;
            this.copySize = copySize;
        }

        @Override
        public long stampRecordSize() {
            return copySize;
        }

        @Override
        public void stamp(MemorySegment destSegment, long destOffset, long size, long walSequenceId, long snapshotSequenceId) {
            if (size < copySize) {
                throw new IllegalArgumentException("Not enough space: required " + copySize + ", available " + size);
            }

            // Копируем данные из источника в назначение
            MemorySegment.copy(sourceSegment, sourceOffset, destSegment, destOffset, copySize);
        }
    }
}