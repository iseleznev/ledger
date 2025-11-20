package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.writer;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer.RingBufferDataTransformer;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

public class MWSRRingBufferWriter implements RingBufferWriter {

    @Override
    public long write(
        MemorySegment sourceMemorySegment,
        long sourceOffset,
        RingBufferHandler ringBufferHandler,
        RingBufferDataTransformer dataTransformer,
        long walSequenceId,
        long snapshotId,
        int maxAttempts
    ) {
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            // Читаем текущее положение читателя
//            VarHandle.acquireFence();

            final long recordSize = dataTransformer.targetRecordSize();

            // Читаем текущее положение для записи через VarHandle
            final long currentStampOffset = ringBufferHandler.acquireWriteOffset();
            final long nextStampOffset = (currentStampOffset + recordSize) % ringBufferHandler.getBufferSize();
            final long currentProcessOffset = ringBufferHandler.getProcessOffset();

            final long bufferSize = ringBufferHandler.getBufferSize();
            final long halfBufferSize = bufferSize / 2;

            long availableSize;
            if (currentStampOffset > currentProcessOffset) {
                availableSize = currentStampOffset < halfBufferSize
                    ? halfBufferSize - currentStampOffset
                    : bufferSize - currentStampOffset;
            } else if (currentProcessOffset > currentStampOffset) {
                availableSize = currentProcessOffset - currentStampOffset;
            } else {
                availableSize = 0;
            }
            if (availableSize > recordSize) {
                availableSize = recordSize;
            }

            if (availableSize < recordSize) {
                if (attempt < 20) {
                    Thread.onSpinWait();
                } else if (attempt < 50) {
                    Thread.yield();
                } else {
                    LockSupport.parkNanos(1_000L << Math.min(attempt - 50, 10));
                }
                continue;
            }

            // Пытаемся атомарно захватить слот через CAS
            final boolean success = ringBufferHandler.compareAndSetWriteOffset(currentStampOffset, nextStampOffset);

            if (!success) {
                // Другой писатель опередил нас
                Thread.onSpinWait();
                continue;
            }

            // Успешно захватили слот - пишем данные
            try {
                final long handled = dataTransformer.transformData(
                    sourceMemorySegment,
                    ringBufferHandler.memorySegment(),
                    sourceOffset,
                    currentStampOffset,
                    availableSize,
                    walSequenceId,
                    snapshotId
                );
                VarHandle.releaseFence();
                return handled;
            } catch (Exception e) {
                // Откатываем stampOffset в случае ошибки (best effort)
                ringBufferHandler.compareAndSetWriteOffset(nextStampOffset, currentStampOffset);
                throw new RuntimeException("Failed to stamp record", e);
            }
        }

        return 0;
    }

}
