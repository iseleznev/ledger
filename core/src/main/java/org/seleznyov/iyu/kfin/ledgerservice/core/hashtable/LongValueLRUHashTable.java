package org.seleznyov.iyu.kfin.ledgerservice.core.hashtable;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

public class LongValueLRUHashTable {

//    private final Arena arena;
//    private final int maxSize; // Максимальный размер кэша (фиксированный)
//    private int capacity; // Capacity hash table (больше maxSize для load factor)
//    private int mask;
//    private MemorySegment memorySegment;
//
//    // LFU список - голова и хвост для быстрого поиска наименее часто используемых
//    private long lfuHeadOffset = -1; // Наименее часто используемый (первый кандидат на eviction)
//    private long lfuTailOffset = -1; // Наиболее часто используемый
//
//    // Временное окно для подсчета частоты (в наносекундах)
//    private final long timeWindowNanos;
//
//    private static final int MAP_ENTRY_SIZE = 64;
//    private static final int EMPTY = 0;
//    private static final int OCCUPIED = 1;
//    private static final int DELETED = 2;
//
//    // Смещения в entry (hash table)
//    private static final int KEY_OFFSET = 0;              // 8 bytes - long key
//    private static final int VALUE_OFFSET = 8;            // 8 bytes - long value
//    private static final int ACCESS_COUNT_OFFSET = 16;    // 4 bytes - количество обращений
//    private static final int LAST_ACCESS_TIME_OFFSET = 20; // 8 bytes - последнее время доступа (nanos)
//    private static final int FREQUENCY_SCORE_OFFSET = 28;  // 4 bytes - частотный score (count/time_window)
//    private static final int STATE_OFFSET = 32;           // 4 bytes - состояние (EMPTY/OCCUPIED/DELETED)
//    private static final int PREV_OFFSET = 36;            // 8 bytes - предыдущий offset в LFU списке
//    private static final int NEXT_OFFSET = 44;            // 8 bytes - следующий offset в LFU списке
//    // 52 bytes used, 12 bytes padding to 64
//
//    // Robin Hood параметры
//    private static final int MAX_PSL = 16; // Максимальный Probe Sequence Length
//    private static final double LOAD_FACTOR = 0.85; // Агрессивный для экономии памяти
//    private static final int PREALLOC_CHUNK = 1_048_576; // 1M элементов
//
//    private int size;
//    private long totalProbes; // Статистика для мониторинга
//    private int maxPsl; // Максимальный PSL в таблице
//
//    /**
//     * Создает LFU кэш с фиксированным размером и временным окном для подсчета частоты.
//     *
//     * @param arena Arena для выделения off-heap памяти
//     * @param maxSize Максимальный размер кэша (фиксированный, при превышении вытесняются наименее частые)
//     * @param timeWindowNanos Временное окно для подсчета частоты в наносекундах (например, 60_000_000_000L = 60 секунд)
//     */
//    public LongValueLRUHashTable(Arena arena, int maxSize, long timeWindowNanos) {
//        this.arena = arena;
//        this.maxSize = maxSize;
//        this.timeWindowNanos = timeWindowNanos;
//
//        // Capacity для hash table больше maxSize для учета load factor
//        this.capacity = nextPowerOfTwo((int) (maxSize / LOAD_FACTOR) + 1);
//        this.mask = capacity - 1;
//
//        this.memorySegment = arena.allocate((long) MAP_ENTRY_SIZE * capacity);
//        this.size = 0;
//        this.totalProbes = 0;
//        this.maxPsl = 0;
//
//        initializeMemory();
//    }
//
//    private void initializeMemory() {
//        // Быстрая инициализация всех entry
//        long totalBytes = (long) capacity * MAP_ENTRY_SIZE;
//        for (long offset = 0; offset < totalBytes; offset += MAP_ENTRY_SIZE) {
//            memorySegment.set(JAVA_INT, offset + STATE_OFFSET, EMPTY);
//            memorySegment.set(JAVA_INT, offset + ACCESS_COUNT_OFFSET, 0);
//            memorySegment.set(JAVA_LONG, offset + LAST_ACCESS_TIME_OFFSET, 0L);
//            memorySegment.set(JAVA_INT, offset + FREQUENCY_SCORE_OFFSET, 0);
//            memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, -1L);
//            memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, -1L);
//        }
//    }
//
//    /**
//     * Robin Hood put - основной метод вставки
//     */
//    public long put(long key, long value) {
//        if (size >= capacity * LOAD_FACTOR) {
//            expandCapacity();
//        }
//
//        // Вычисляем hash и идеальный индекс для ключа
//        int hashCode = hash(key);
//        int idealIndex = hashCode & mask;
//
//        // Элемент для вставки
//        long insertKey = key;
//        long insertValue = value;
//
//        int currentIndex = idealIndex;
//        int currentPsl = 0;
//
//        while (currentPsl <= MAX_PSL) {
//            long currentOffset = (long) currentIndex * MAP_ENTRY_SIZE;
//            int state = memorySegment.get(JAVA_INT, currentOffset + STATE_OFFSET);
//
//            if (state == EMPTY || state == DELETED) {
//                // Вставляем элемент - inline операции для скорости
//                memorySegment.set(JAVA_LONG, currentOffset + KEY_OFFSET, insertKey);
//                memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, insertValue);
//                memorySegment.set(JAVA_INT, currentOffset + STATE_OFFSET, OCCUPIED);
//
//                newestOffset = (newestOffset + 16) % timelineBufferMemorySegment.byteSize();
//                long hashTableOffset = timelineBufferMemorySegment.get(JAVA_LONG, newestOffset + HASH_TABLE_OFFSET);
//                if (hashTableOffset != -1) {
//                    memorySegment.set(JAVA_LONG, hashTableOffset + STATE_OFFSET, DELETED);
//                    timelineBufferMemorySegment.set(JAVA_LONG, newestOffset + HASH_TABLE_OFFSET, currentOffset);
//                }
//
//                if (state == EMPTY) size++;
//                if (currentPsl > maxPsl) maxPsl = currentPsl;
//                totalProbes += currentPsl + 1;
//                return currentOffset;
//            }
//
//            if (state == OCCUPIED) {
//                long existingKey = memorySegment.get(JAVA_LONG, currentOffset + KEY_OFFSET);
//
//                // Проверяем на обновление существующего ключа
//                if (existingKey == insertKey) {
//                    // Обновление - inline операции
//                    memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, insertValue);
//
//                    newestOffset = (newestOffset + 16) % timelineBufferMemorySegment.byteSize();
//                    long hashTableOffset = timelineBufferMemorySegment.get(JAVA_LONG, newestOffset + HASH_TABLE_OFFSET);
//                    if (hashTableOffset != -1) {
//                        memorySegment.set(JAVA_LONG, hashTableOffset + STATE_OFFSET, DELETED);
//                        timelineBufferMemorySegment.set(JAVA_LONG, newestOffset + HASH_TABLE_OFFSET, currentOffset);
//                    } else {
////                        timelineBufferMemorySegment.set(JAVA_LONG, newestOffset + HASH_TABLE_OFFSET, currentOffset);
////                        final long nextHashTableOffset = timelineBufferMemorySegment.get(JAVA_LONG, newestOffset + 16 + HASH_TABLE_OFFSET);
////                        final long nextBusyOffset = timelineBufferMemorySegment.get(JAVA_LONG, newestOffset + 16 + TIMELINE_BUFFER_NEXT_BUSY_INDEX_OFFSET);
////                        if (nextBusyOffset != -1) {}
//                    }
//
//                    return currentOffset; // Обновление, не вставка
//                }
//
//                // Robin Hood логика: вычисляем PSL существующего элемента
//                int existingHash = hash(existingKey);
//                int existingIdeal = existingHash & mask;
//                int existingPsl = (currentIndex - existingIdeal + capacity) & mask;
//
//                // Если наш PSL больше - вытесняем существующий элемент
//                if (currentPsl > existingPsl) {
//                    // Сохраняем существующий элемент для дальнейшей вставки
//                    long tempValue = memorySegment.get(JAVA_LONG, currentOffset + VALUE_OFFSET);
//
//                    // Записываем наш элемент на место существующего
//                    memorySegment.set(JAVA_LONG, currentOffset + KEY_OFFSET, insertKey);
//                    memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, insertValue);
//
//                    // Продолжаем с вытесненным элементом
//                    insertKey = existingKey;
//                    insertValue = tempValue;
//                    currentPsl = existingPsl;
//                }
//            }
//
//            currentIndex = (currentIndex + 1) & mask;
//            currentPsl++;
//        }
//
//        // Если PSL превысил лимит - расширяем таблицу и пытаемся снова
//        expandCapacity();
//        return put(key, value);
//    }
//
//    public void updateValue(long currentOffset, long value) {
//        memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, value);
//    }
//
//    /**
//     * Получить offset записи по ключу.
//     *
//     * @param key long ключ
//     * @return offset в memory segment или -1 если не найден
//     */
//    public long offset(long key) {
//        int hashCode = hash(key);
//        int index = hashCode & mask;
//        int psl = 0;
//
//        int maxSearch = Math.min(maxPsl + 2, MAX_PSL);
//
//        while (psl <= maxSearch) {
//            long offset = (long) index * MAP_ENTRY_SIZE;
//            int state = memorySegment.get(JAVA_INT, offset + STATE_OFFSET);
//
//            if (state == EMPTY) return -1;
//
//            if (state == OCCUPIED) {
//                long entryKey = memorySegment.get(JAVA_LONG, offset + KEY_OFFSET);
//
//                if (entryKey == key) {
//                    return offset;
//                }
//            }
//
//            index = (index + 1) & mask;
//            psl++;
//        }
//
//        return -1;
//    }
//
//
//    /**
//     * Robin Hood поиск - оптимизированный для скорости.
//     * Возвращает значение по ключу.
//     *
//     * @param key long ключ
//     * @return значение или -1 если не найден
//     */
//    public long get(long key) {
//        int hashCode = hash(key);
//        int index = hashCode & mask;
//        int psl = 0;
//
//        // Ограничиваем поиск максимальным PSL в таблице + небольшой буфер
//        int maxSearch = Math.min(maxPsl + 2, MAX_PSL);
//
//        while (psl <= maxSearch) {
//            long offset = (long) index * MAP_ENTRY_SIZE;
//            int state = memorySegment.get(JAVA_INT, offset + STATE_OFFSET);
//
//            if (state == EMPTY) {
//                return -1; // Элемент не найден
//            }
//
//            if (state == OCCUPIED) {
//                long entryKey = memorySegment.get(JAVA_LONG, offset + KEY_OFFSET);
//
//                if (entryKey == key) {
//                    return memorySegment.get(JAVA_LONG, offset + VALUE_OFFSET);
//                }
//            }
//
//            index = (index + 1) & mask;
//            psl++;
//        }
//
//        return -1;
//    }
//
//    public long value(long offset) {
//        return memorySegment.get(JAVA_LONG, offset + VALUE_OFFSET);
//    }
//
//    public void value(long offset, long value) {
//        memorySegment.set(JAVA_LONG, offset + VALUE_OFFSET, value);
//    }
//
//    /**
//     * Удаляет элемент из таблицы по ключу.
//     *
//     * @param key long ключ для удаления
//     * @return true если элемент был найден и удален, false иначе
//     */
//    public boolean remove(long key) {
//        int hashCode = hash(key);
//        int index = hashCode & mask;
//        int psl = 0;
//
//        while (psl <= maxPsl + 2) {
//            long offset = (long) index * MAP_ENTRY_SIZE;
//            int state = memorySegment.get(JAVA_INT, offset + STATE_OFFSET);
//
//            if (state == EMPTY) return false;
//
//            if (state == OCCUPIED) {
//                long entryKey = memorySegment.get(JAVA_LONG, offset + KEY_OFFSET);
//
//                if (entryKey == key) {
//                    memorySegment.set(JAVA_INT, offset + STATE_OFFSET, DELETED);
//                    size--;
//                    return true;
//                }
//            }
//
//            index = (index + 1) & mask;
//            psl++;
//        }
//
//        return false;
//    }
//
//    /**
//     * Расширение таблицы с preallocation чанками
//     */
//    private void expandCapacity() {
//        int newCapacity = Math.max(capacity * 2,
//            nextPowerOfTwo((int) (size / LOAD_FACTOR) + PREALLOC_CHUNK));
//
//        resize(newCapacity);
//    }
//
//    /**
//     * Изменяет размер таблицы с полным rehash всех элементов.
//     *
//     * @param newCapacity новая емкость (должна быть больше текущей)
//     */
//    private void resize(int newCapacity) {
//        if (newCapacity <= capacity) {
//            throw new IllegalArgumentException("New capacity must be greater than current");
//        }
//
//        // Сохраняем старые данные
//        MemorySegment oldMemory = memorySegment;
//        int oldCapacity = capacity;
//        int oldSize = size;
//
//        // Выделяем новую память
//        this.capacity = nextPowerOfTwo(newCapacity);
//        this.mask = capacity - 1;
//        this.memorySegment = arena.allocate((long) MAP_ENTRY_SIZE * capacity);
//        this.size = 0;
//        this.maxPsl = 0;
//
//        initializeMemory();
//
//        try {
//            // Полный rehash с Robin Hood
//            for (int oldIndex = 0; oldIndex < oldCapacity; oldIndex++) {
//                long oldOffset = (long) oldIndex * MAP_ENTRY_SIZE;
//                int state = oldMemory.get(JAVA_INT, oldOffset + STATE_OFFSET);
//
//                if (state == OCCUPIED) {
//                    long key = oldMemory.get(JAVA_LONG, oldOffset + KEY_OFFSET);
//                    long value = oldMemory.get(JAVA_LONG, oldOffset + VALUE_OFFSET);
//
//                    put(key, value);
//                }
//            }
//
//            if (size != oldSize) {
//                throw new IllegalStateException("Size mismatch after resize: expected " +
//                    oldSize + " but got " + size);
//            }
//
//        } catch (Exception e) {
//            // Откат при ошибке
//            this.memorySegment = oldMemory;
//            this.capacity = oldCapacity;
//            this.mask = oldCapacity - 1;
//            this.size = oldSize;
//            throw new RuntimeException("Failed to resize hash table", e);
//        }
//    }
//
//    /**
//     * Optimized FNV-1a hash для long ключа.
//     * Используется для вычисления идеального индекса в Robin Hood хешировании.
//     *
//     * @param key long ключ для хеширования
//     * @return hash code для использования с PSL (Probe Sequence Length)
//     */
//    private static int hash(long key) {
//        long hash = 0xcbf29ce484222325L; // FNV offset basis
//
//        // Обрабатываем все 8 байт ключа
//        hash ^= key & 0xFF;
//        hash *= 0x100000001b3L; // FNV prime
//        hash ^= (key >>> 8) & 0xFF;
//        hash *= 0x100000001b3L;
//        hash ^= (key >>> 16) & 0xFF;
//        hash *= 0x100000001b3L;
//        hash ^= (key >>> 24) & 0xFF;
//        hash *= 0x100000001b3L;
//        hash ^= (key >>> 32) & 0xFF;
//        hash *= 0x100000001b3L;
//        hash ^= (key >>> 40) & 0xFF;
//        hash *= 0x100000001b3L;
//        hash ^= (key >>> 48) & 0xFF;
//        hash *= 0x100000001b3L;
//        hash ^= (key >>> 56) & 0xFF;
//        hash *= 0x100000001b3L;
//
//        // Финальное смешивание для лучшего распределения
//        return (int) (hash ^ (hash >>> 32));
//    }
//
//    private static int nextPowerOfTwo(int n) {
//        if (n <= 1) return 1;
//        n--;
//        n |= n >>> 1;
//        n |= n >>> 2;
//        n |= n >>> 4;
//        n |= n >>> 8;
//        n |= n >>> 16;
//        return n + 1;
//    }
//
//    // Утилиты и статистика
//    public double loadFactor() {
//        return (double) size / capacity;
//    }
//
//    public int size() {
//        return size;
//    }
//
//    public int capacity() {
//        return capacity;
//    }
//
//    public double averageProbeLength() {
//        return size > 0 ? (double) totalProbes / size : 0.0;
//    }
//
//    public int maxProbeLength() {
//        return maxPsl;
//    }
//
//    /**
//     * Статистика для мониторинга производительности
//     */
//    public String getStats() {
//        return String.format(
//            "AccountStateMap Stats: size=%d, capacity=%d, loadFactor=%.2f, avgPSL=%.2f, maxPSL=%d",
//            size, capacity, loadFactor(), averageProbeLength(), maxPsl
//        );
//    }
//
//    /**
//     * Проверка необходимости cleanup (удаление DELETED ячеек)
//     */
//    public boolean needsCleanup() {
//        // Если много DELETED ячеек и низкий load factor
//        return loadFactor() < 0.5 && maxPsl > 8;
//    }
//
//    /**
//     * Cleanup - удаление DELETED ячеек через rebuild
//     */
//    public void cleanup() {
//        if (!needsCleanup()) return;
//
//        int optimalCapacity = Math.max(nextPowerOfTwo((int) (size / LOAD_FACTOR)), PREALLOC_CHUNK);
//        resize(optimalCapacity);
//    }
}