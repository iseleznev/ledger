package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.RingBufferStamper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Off-heap overflow queue реализация на основе MemorySegment.
 * Использует подход аналогичный AccountPartitionHashTable - off-heap память без vendor-lock.
 *
 * Структура записи в overflow queue:
 * [walSequenceId: 8 bytes][snapshotSequenceId: 8 bytes][recordSize: 4 bytes][data: recordSize bytes]
 */
public class MemorySegmentOverflowQueue implements OverflowQueue {

    private static final Logger log = LoggerFactory.getLogger(MemorySegmentOverflowQueue.class);

    private static final VarHandle LONG_HANDLE = ValueLayout.JAVA_LONG.varHandle();
    private static final VarHandle INT_HANDLE = ValueLayout.JAVA_INT.varHandle();

    // Смещения для заголовка записи
    private static final long WAL_SEQ_ID_OFFSET = 0;
    private static final long SNAPSHOT_SEQ_ID_OFFSET = 8;
    private static final long RECORD_SIZE_OFFSET = 16;
    private static final long HEADER_SIZE = 20; // 8 + 8 + 4

    // VarHandles для индексов
    private static final VarHandle HEAD_VAR_HANDLE;
    private static final VarHandle TAIL_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            HEAD_VAR_HANDLE = lookup.findVarHandle(
                MemorySegmentOverflowQueue.class, "headIndex", long.class);
            TAIL_VAR_HANDLE = lookup.findVarHandle(
                MemorySegmentOverflowQueue.class, "tailIndex", long.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final Arena arena;
    private final MemorySegment memorySegment;
    private final long capacity; // Максимальное количество записей
    private final int maxRecordSize;
    private final long entrySize; // Размер одной записи с заголовком

    private long headIndex; // Индекс для чтения (drain)
    private long tailIndex; // Индекс для записи (enqueue)

    private final AtomicLong totalEnqueued;
    private final AtomicLong totalDrained;

    /**
     * Создает overflow queue с использованием off-heap памяти.
     *
     * @param capacity максимальное количество записей в overflow queue
     * @param maxRecordSize максимальный размер одной записи в байтах
     */
    public MemorySegmentOverflowQueue(long capacity, int maxRecordSize) {
        this.capacity = capacity;
        this.maxRecordSize = maxRecordSize;
        this.entrySize = HEADER_SIZE + maxRecordSize;

        // Выделяем off-heap память через Arena
        this.arena = Arena.ofShared();
        long totalSize = capacity * entrySize;
        this.memorySegment = arena.allocate(totalSize, 64); // 64-byte alignment

        this.headIndex = 0;
        this.tailIndex = 0;
        this.totalEnqueued = new AtomicLong(0);
        this.totalDrained = new AtomicLong(0);

        log.info("MemorySegment overflow queue initialized: capacity={}, maxRecordSize={}, totalSize={} bytes",
            capacity, maxRecordSize, totalSize);
    }

    @Override
    public long enqueue(RingBufferStamper stamper, long walSequenceId, long snapshotSequenceId) {
        long recordSize = stamper.stampRecordSize();

        if (recordSize > maxRecordSize) {
            throw new IllegalArgumentException(
                String.format("Record size %d exceeds max record size %d", recordSize, maxRecordSize));
        }

        // Проверяем, есть ли место
        long currentTail = (long) TAIL_VAR_HANDLE.getAcquire(this);
        long currentHead = (long) HEAD_VAR_HANDLE.getAcquire(this);
        long currentSize = currentTail - currentHead;

        if (currentSize >= capacity) {
            throw new IllegalStateException(
                String.format("Overflow queue is full: capacity=%d, size=%d", capacity, currentSize));
        }

        // Вычисляем позицию для записи
        long entryIndex = currentTail % capacity;
        long entryOffset = entryIndex * entrySize;

        // Записываем заголовок
        LONG_HANDLE.set(memorySegment, entryOffset + WAL_SEQ_ID_OFFSET, walSequenceId);
        LONG_HANDLE.set(memorySegment, entryOffset + SNAPSHOT_SEQ_ID_OFFSET, snapshotSequenceId);
        INT_HANDLE.set(memorySegment, entryOffset + RECORD_SIZE_OFFSET, (int) recordSize);

        // Записываем данные через stamper
        long dataOffset = entryOffset + HEADER_SIZE;
        stamper.stamp(memorySegment, dataOffset, recordSize, walSequenceId, snapshotSequenceId);

        // Увеличиваем tail индекс
        TAIL_VAR_HANDLE.setRelease(this, currentTail + 1);
        totalEnqueued.incrementAndGet();

        log.debug("Enqueued record to overflow: walSeqId={}, snapshotSeqId={}, index={}, size={}",
            walSequenceId, snapshotSequenceId, currentTail, currentSize + 1);

        return currentTail;
    }

    @Override
    public long drain(RingBufferHandler ringBufferHandler, long maxRecords, int maxAttempts) {
        long drained = 0;

        for (long i = 0; i < maxRecords; i++) {
            long currentHead = (long) HEAD_VAR_HANDLE.getAcquire(this);
            long currentTail = (long) TAIL_VAR_HANDLE.getAcquire(this);

            // Проверяем, есть ли записи для drain
            if (currentHead >= currentTail) {
                break; // Очередь пуста
            }

            // Читаем запись
            long entryIndex = currentHead % capacity;
            long entryOffset = entryIndex * entrySize;

            long walSeqId = (long) LONG_HANDLE.get(memorySegment, entryOffset + WAL_SEQ_ID_OFFSET);
            long snapshotSeqId = (long) LONG_HANDLE.get(memorySegment, entryOffset + SNAPSHOT_SEQ_ID_OFFSET);
            int recordSize = (int) INT_HANDLE.get(memorySegment, entryOffset + RECORD_SIZE_OFFSET);
            long dataOffset = entryOffset + HEADER_SIZE;

            // Создаем stamper для записи в ring buffer
            MemorySegmentStamper stamper = new MemorySegmentStamper(memorySegment, dataOffset, recordSize);

            // Пытаемся записать в primary buffer
            boolean stamped = tryStampToPrimaryBuffer(
                ringBufferHandler, stamper, walSeqId, snapshotSeqId, maxAttempts);

            if (stamped) {
                // Успешно перенесли, увеличиваем head
                HEAD_VAR_HANDLE.setRelease(this, currentHead + 1);
                totalDrained.incrementAndGet();
                drained++;

                log.debug("Drained record from overflow: walSeqId={}, snapshotSeqId={}, index={}",
                    walSeqId, snapshotSeqId, currentHead);
            } else {
                // Не удалось записать, останавливаем drain
                log.debug("Failed to drain record to primary buffer, stopping drain");
                break;
            }
        }

        return drained;
    }

    @Override
    public long size() {
        long tail = (long) TAIL_VAR_HANDLE.getAcquire(this);
        long head = (long) HEAD_VAR_HANDLE.getAcquire(this);
        return tail - head;
    }

    @Override
    public long getTotalEnqueued() {
        return totalEnqueued.get();
    }

    @Override
    public long getTotalDrained() {
        return totalDrained.get();
    }

    @Override
    public void compact() {
        // Для MemorySegment-based очереди компактификация не требуется
        // Память переиспользуется циклически через модуль capacity
        long currentSize = size();
        log.debug("Overflow queue compact called: current size={}", currentSize);
    }

    @Override
    public void close() {
        try {
            arena.close();
            log.info("MemorySegment overflow queue closed");
        } catch (Exception e) {
            log.error("Error closing overflow queue", e);
        }
    }

    /**
     * Пытается записать в primary buffer с учетом типа handler.
     */
    private boolean tryStampToPrimaryBuffer(
        RingBufferHandler handler,
        MemorySegmentStamper stamper,
        long walSeqId,
        long snapshotSeqId,
        int maxAttempts
    ) {
        if (handler instanceof SWSRRingBufferHandler sHandler) {
            return sHandler.tryStampForward(stamper, walSeqId, snapshotSeqId, maxAttempts);
        } else if (handler instanceof PipelineSWSRRingBufferHandler pHandler) {
            return pHandler.tryStampForward(stamper, walSeqId, snapshotSeqId, maxAttempts);
        } else {
            log.error("Unsupported ring buffer handler type: {}", handler.getClass());
            return false;
        }
    }

    /**
     * Stamper для записи из MemorySegment в ring buffer.
     */
    private static class MemorySegmentStamper implements RingBufferStamper {
        private final MemorySegment sourceSegment;
        private final long sourceOffset;
        private final int recordSize;

        MemorySegmentStamper(MemorySegment sourceSegment, long sourceOffset, int recordSize) {
            this.sourceSegment = sourceSegment;
            this.sourceOffset = sourceOffset;
            this.recordSize = recordSize;
        }

        @Override
        public void stamp(MemorySegment memorySegment, long stampOffset, long availableSize,
                          long walSequenceId, long stateSequenceId) {
            // Копируем данные из overflow в ring buffer
            MemorySegment.copy(sourceSegment, sourceOffset, memorySegment, stampOffset, recordSize);
        }

        @Override
        public void setLongValue(long value) {
            // Not used for overflow drain
        }

        @Override
        public void sourceOffset(long offset) {
            // Not used for overflow drain
        }

        @Override
        public void sourceMemorySegment(MemorySegment sourceMemorySegment) {
            // Not used for overflow drain
        }

        @Override
        public long stampRecordSize() {
            return recordSize;
        }
    }

    /**
     * Получить текущую емкость overflow queue.
     */
    public long getCapacity() {
        return capacity;
    }

    /**
     * Получить процент заполненности overflow queue.
     */
    public double getUtilization() {
        long currentSize = size();
        return (double) currentSize / capacity;
    }
}