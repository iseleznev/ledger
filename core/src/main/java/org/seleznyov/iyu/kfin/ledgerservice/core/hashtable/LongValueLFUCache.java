package org.seleznyov.iyu.kfin.ledgerservice.core.hashtable;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * LFU (Least Frequently Used) кэш с временным окном для подсчета частоты.
 *
 * Вытесняет наименее часто используемые элементы на основе:
 * - Количества обращений за временное окно
 * - Frequency score = accessCount / timeElapsed
 *
 * Использует Robin Hood хеширование для быстрого поиска.
 * Использует doubly-linked list для быстрого поиска элемента с минимальной частотой.
 *
 * Off-heap память через Java Foreign Memory API.
 */
public class LongValueLFUCache {
// POSIX madvise(MADV_WILLNEED)

    private final Arena arena;
    private final int maxSize; // Максимальный размер кэша (фиксированный)
    private int capacity; // Capacity hash table (больше maxSize для load factor)
    private int mask;
    private MemorySegment memorySegment;

    // LFU список - голова и хвост для быстрого поиска наименее часто используемых
    private long lfuHeadOffset = -1; // Наименее часто используемый (первый кандидат на eviction)
    private long lfuTailOffset = -1; // Наиболее часто используемый

    // Временное окно для подсчета частоты (в наносекундах)
    private final long timeWindowNanos;

    private static final int MAP_ENTRY_SIZE = 64;
    private static final int EMPTY = 0;
    private static final int OCCUPIED = 1;
    private static final int DELETED = 2;

    // Смещения в entry (hash table)
    private static final int KEY_OFFSET = 0;              // 8 bytes - long key
    private static final int VALUE_OFFSET = 8;            // 8 bytes - long value
    private static final int ACCESS_COUNT_OFFSET = 16;    // 4 bytes - количество обращений
    private static final int LAST_ACCESS_TIME_OFFSET = 20; // 8 bytes - последнее время доступа (nanos)
    private static final int FREQUENCY_SCORE_OFFSET = 28;  // 4 bytes - частотный score (count/time_window)
    private static final int STATE_OFFSET = 32;           // 4 bytes - состояние (EMPTY/OCCUPIED/DELETED)
    private static final int PREV_OFFSET = 36;            // 8 bytes - предыдущий offset в LFU списке
    private static final int NEXT_OFFSET = 44;            // 8 bytes - следующий offset в LFU списке
    private static final int FIRST_ACCESS_TIME_OFFSET = 52; // 8 bytes - время первого доступа в текущем окне
    // 60 bytes used, 4 bytes padding to 64

    // Robin Hood параметры
    private static final int MAX_PSL = 16; // Максимальный Probe Sequence Length
    private static final double LOAD_FACTOR = 0.75;

    private int size;
    private long totalProbes; // Статистика для мониторинга
    private int maxPsl; // Максимальный PSL в таблице
    private long evictionCount = 0; // Количество вытеснений

    /**
     * Создает LFU кэш с фиксированным размером и временным окном для подсчета частоты.
     *
     * @param arena Arena для выделения off-heap памяти
     * @param maxSize Максимальный размер кэша (фиксированный, при превышении вытесняются наименее частые)
     * @param timeWindowNanos Временное окно для подсчета частоты в наносекундах (например, 60_000_000_000L = 60 секунд)
     */
    public LongValueLFUCache(Arena arena, int maxSize, long timeWindowNanos) {
        this.arena = arena;
        this.maxSize = maxSize;
        this.timeWindowNanos = timeWindowNanos;

        // Capacity для hash table больше maxSize для учета load factor
        this.capacity = nextPowerOfTwo((int) (maxSize / LOAD_FACTOR) + 1);
        this.mask = capacity - 1;

        this.memorySegment = arena.allocate((long) MAP_ENTRY_SIZE * capacity);
        this.size = 0;
        this.totalProbes = 0;
        this.maxPsl = 0;

        initializeMemory();
    }

    private void initializeMemory() {
        // Быстрая инициализация всех entry
        long totalBytes = (long) capacity * MAP_ENTRY_SIZE;
        for (long offset = 0; offset < totalBytes; offset += MAP_ENTRY_SIZE) {
            memorySegment.set(JAVA_INT, offset + STATE_OFFSET, EMPTY);
            memorySegment.set(JAVA_INT, offset + ACCESS_COUNT_OFFSET, 0);
            memorySegment.set(JAVA_LONG, offset + LAST_ACCESS_TIME_OFFSET, 0L);
            memorySegment.set(JAVA_LONG, offset + FIRST_ACCESS_TIME_OFFSET, 0L);
            memorySegment.set(JAVA_INT, offset + FREQUENCY_SCORE_OFFSET, 0);
            memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, -1L);
            memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, -1L);
        }
    }

    /**
     * Вставляет или обновляет элемент в кэше.
     * Если кэш полон - вытесняет наименее часто используемый элемент.
     */
    public long put(long key, long value) {
        long currentTime = System.nanoTime();

        // Ищем существующий ключ
        long existingOffset = findOffset(key);

        if (existingOffset != -1) {
            // Обновление существующего элемента
            memorySegment.set(JAVA_LONG, existingOffset + VALUE_OFFSET, value);
            updateAccessStats(existingOffset, currentTime);
            reorderInLFUList(existingOffset);
            return existingOffset;
        }

        // Новый элемент - проверяем, есть ли место
        if (size >= maxSize) {
            evictLeastFrequent();
        }

        // Вставляем новый элемент с Robin Hood hashing
        return insertNew(key, value, currentTime);
    }

    /**
     * Получает значение по ключу и обновляет статистику доступа.
     */
    public long get(long key) {
        long offset = findOffset(key);
        if (offset == -1) {
            return -1; // Элемент не найден
        }

        long currentTime = System.nanoTime();
        updateAccessStats(offset, currentTime);
        reorderInLFUList(offset);

        return memorySegment.get(JAVA_LONG, offset + VALUE_OFFSET);
    }

    /**
     * Находит offset элемента по ключу используя Robin Hood hashing.
     */
    private long findOffset(long key) {
        int hashCode = hash(key);
        int index = hashCode & mask;
        int psl = 0;

        int maxSearch = Math.min(maxPsl + 2, MAX_PSL);

        while (psl <= maxSearch) {
            long offset = (long) index * MAP_ENTRY_SIZE;
            int state = memorySegment.get(JAVA_INT, offset + STATE_OFFSET);

            if (state == EMPTY) return -1;

            if (state == OCCUPIED) {
                long entryKey = memorySegment.get(JAVA_LONG, offset + KEY_OFFSET);
                if (entryKey == key) {
                    return offset;
                }
            }

            index = (index + 1) & mask;
            psl++;
        }

        return -1;
    }

    /**
     * Вставляет новый элемент используя Robin Hood hashing.
     */
    private long insertNew(long key, long value, long currentTime) {
        int hashCode = hash(key);
        int idealIndex = hashCode & mask;

        long insertKey = key;
        long insertValue = value;
        int insertAccessCount = 1;
        long insertFirstAccessTime = currentTime;
        long insertLastAccessTime = currentTime;

        int currentIndex = idealIndex;
        int currentPsl = 0;

        while (currentPsl <= MAX_PSL) {
            long currentOffset = (long) currentIndex * MAP_ENTRY_SIZE;
            int state = memorySegment.get(JAVA_INT, currentOffset + STATE_OFFSET);

            if (state == EMPTY || state == DELETED) {
                // Вставляем элемент
                memorySegment.set(JAVA_LONG, currentOffset + KEY_OFFSET, insertKey);
                memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, insertValue);
                memorySegment.set(JAVA_INT, currentOffset + ACCESS_COUNT_OFFSET, insertAccessCount);
                memorySegment.set(JAVA_LONG, currentOffset + FIRST_ACCESS_TIME_OFFSET, insertFirstAccessTime);
                memorySegment.set(JAVA_LONG, currentOffset + LAST_ACCESS_TIME_OFFSET, insertLastAccessTime);
                memorySegment.set(JAVA_INT, currentOffset + STATE_OFFSET, OCCUPIED);

                // Вычисляем frequency score
                int frequencyScore = calculateFrequencyScore(insertAccessCount, insertFirstAccessTime, currentTime);
                memorySegment.set(JAVA_INT, currentOffset + FREQUENCY_SCORE_OFFSET, frequencyScore);

                // Добавляем в LFU список
                addToLFUList(currentOffset);

                if (state == EMPTY) size++;
                if (currentPsl > maxPsl) maxPsl = currentPsl;
                totalProbes += currentPsl + 1;

                return currentOffset;
            }

            if (state == OCCUPIED) {
                long existingKey = memorySegment.get(JAVA_LONG, currentOffset + KEY_OFFSET);

                // Обновление существующего ключа
                if (existingKey == insertKey) {
                    memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, insertValue);
                    updateAccessStats(currentOffset, currentTime);
                    reorderInLFUList(currentOffset);
                    return currentOffset;
                }

                // Robin Hood логика
                int existingHash = hash(existingKey);
                int existingIdeal = existingHash & mask;
                int existingPsl = (currentIndex - existingIdeal + capacity) & mask;

                if (currentPsl > existingPsl) {
                    // Swap: вытесняем существующий элемент
                    long tempValue = memorySegment.get(JAVA_LONG, currentOffset + VALUE_OFFSET);
                    int tempAccessCount = memorySegment.get(JAVA_INT, currentOffset + ACCESS_COUNT_OFFSET);
                    long tempFirstAccessTime = memorySegment.get(JAVA_LONG, currentOffset + FIRST_ACCESS_TIME_OFFSET);
                    long tempLastAccessTime = memorySegment.get(JAVA_LONG, currentOffset + LAST_ACCESS_TIME_OFFSET);

                    memorySegment.set(JAVA_LONG, currentOffset + KEY_OFFSET, insertKey);
                    memorySegment.set(JAVA_LONG, currentOffset + VALUE_OFFSET, insertValue);
                    memorySegment.set(JAVA_INT, currentOffset + ACCESS_COUNT_OFFSET, insertAccessCount);
                    memorySegment.set(JAVA_LONG, currentOffset + FIRST_ACCESS_TIME_OFFSET, insertFirstAccessTime);
                    memorySegment.set(JAVA_LONG, currentOffset + LAST_ACCESS_TIME_OFFSET, insertLastAccessTime);

                    insertKey = existingKey;
                    insertValue = tempValue;
                    insertAccessCount = tempAccessCount;
                    insertFirstAccessTime = tempFirstAccessTime;
                    insertLastAccessTime = tempLastAccessTime;
                    currentPsl = existingPsl;
                }
            }

            currentIndex = (currentIndex + 1) & mask;
            currentPsl++;
        }

        throw new IllegalStateException("Failed to insert element - PSL exceeded max");
    }

    /**
     * Обновляет статистику доступа к элементу.
     */
    private void updateAccessStats(long offset, long currentTime) {
        int accessCount = memorySegment.get(JAVA_INT, offset + ACCESS_COUNT_OFFSET);
        long firstAccessTime = memorySegment.get(JAVA_LONG, offset + FIRST_ACCESS_TIME_OFFSET);

        // Проверяем, нужно ли сбросить окно
        long timeSinceFirst = currentTime - firstAccessTime;
        if (timeSinceFirst > timeWindowNanos) {
            // Начинаем новое окно
            firstAccessTime = currentTime;
            accessCount = 0;
        }

        accessCount++;

        memorySegment.set(JAVA_INT, offset + ACCESS_COUNT_OFFSET, accessCount);
        memorySegment.set(JAVA_LONG, offset + FIRST_ACCESS_TIME_OFFSET, firstAccessTime);
        memorySegment.set(JAVA_LONG, offset + LAST_ACCESS_TIME_OFFSET, currentTime);

        // Обновляем frequency score
        int frequencyScore = calculateFrequencyScore(accessCount, firstAccessTime, currentTime);
        memorySegment.set(JAVA_INT, offset + FREQUENCY_SCORE_OFFSET, frequencyScore);
    }

    /**
     * Вычисляет frequency score как (accessCount * 1000000) / timeElapsedMillis.
     * Используем целочисленную арифметику для скорости.
     */
    private int calculateFrequencyScore(int accessCount, long firstAccessTime, long currentTime) {
        long timeElapsed = currentTime - firstAccessTime;
        if (timeElapsed == 0) {
            return Integer.MAX_VALUE; // Только что добавленный элемент
        }

        long timeElapsedMillis = timeElapsed / 1_000_000;
        if (timeElapsedMillis == 0) {
            timeElapsedMillis = 1;
        }

        long score = ((long) accessCount * 1_000_000) / timeElapsedMillis;
        return (int) Math.min(score, Integer.MAX_VALUE);
    }

    /**
     * Вытесняет наименее часто используемый элемент (голова LFU списка).
     */
    private void evictLeastFrequent() {
        if (lfuHeadOffset == -1) {
            throw new IllegalStateException("Cannot evict from empty cache");
        }

        long evictOffset = lfuHeadOffset;

        // Удаляем из LFU списка
        removeFromLFUList(evictOffset);

        // Помечаем как DELETED
        memorySegment.set(JAVA_INT, evictOffset + STATE_OFFSET, DELETED);
        size--;
        evictionCount++;
    }

    /**
     * Добавляет элемент в хвост LFU списка (наиболее часто используемый).
     */
    private void addToLFUList(long offset) {
        if (lfuTailOffset == -1) {
            // Первый элемент
            lfuHeadOffset = offset;
            lfuTailOffset = offset;
            memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, -1L);
            memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, -1L);
        } else {
            // Добавляем в хвост
            memorySegment.set(JAVA_LONG, lfuTailOffset + NEXT_OFFSET, offset);
            memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, lfuTailOffset);
            memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, -1L);
            lfuTailOffset = offset;
        }
    }

    /**
     * Удаляет элемент из LFU списка.
     */
    private void removeFromLFUList(long offset) {
        long prev = memorySegment.get(JAVA_LONG, offset + PREV_OFFSET);
        long next = memorySegment.get(JAVA_LONG, offset + NEXT_OFFSET);

        if (prev != -1) {
            memorySegment.set(JAVA_LONG, prev + NEXT_OFFSET, next);
        } else {
            lfuHeadOffset = next;
        }

        if (next != -1) {
            memorySegment.set(JAVA_LONG, next + PREV_OFFSET, prev);
        } else {
            lfuTailOffset = prev;
        }

        memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, -1L);
        memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, -1L);
    }

    /**
     * Переупорядочивает элемент в LFU списке на основе его frequency score.
     * Элементы с более высоким score перемещаются ближе к хвосту.
     */
    private void reorderInLFUList(long offset) {
        int currentScore = memorySegment.get(JAVA_INT, offset + FREQUENCY_SCORE_OFFSET);

        // Удаляем из текущей позиции
        removeFromLFUList(offset);

        // Ищем правильное место для вставки (сортированный список по score)
        long insertAfter = -1;
        long current = lfuHeadOffset;

        while (current != -1) {
            int score = memorySegment.get(JAVA_INT, current + FREQUENCY_SCORE_OFFSET);
            if (score <= currentScore) {
                insertAfter = current;
                current = memorySegment.get(JAVA_LONG, current + NEXT_OFFSET);
            } else {
                break;
            }
        }

        // Вставляем после insertAfter
        if (insertAfter == -1) {
            // Вставляем в голову
            if (lfuHeadOffset != -1) {
                memorySegment.set(JAVA_LONG, lfuHeadOffset + PREV_OFFSET, offset);
            }
            memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, lfuHeadOffset);
            memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, -1L);
            lfuHeadOffset = offset;
            if (lfuTailOffset == -1) {
                lfuTailOffset = offset;
            }
        } else {
            long next = memorySegment.get(JAVA_LONG, insertAfter + NEXT_OFFSET);
            memorySegment.set(JAVA_LONG, insertAfter + NEXT_OFFSET, offset);
            memorySegment.set(JAVA_LONG, offset + PREV_OFFSET, insertAfter);
            memorySegment.set(JAVA_LONG, offset + NEXT_OFFSET, next);

            if (next != -1) {
                memorySegment.set(JAVA_LONG, next + PREV_OFFSET, offset);
            } else {
                lfuTailOffset = offset;
            }
        }
    }

    /**
     * FNV-1a hash для long ключа.
     */
    private static int hash(long key) {
        long hash = 0xcbf29ce484222325L; // FNV offset basis

        hash ^= key & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 8) & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 16) & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 24) & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 32) & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 40) & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 48) & 0xFF;
        hash *= 0x100000001b3L;
        hash ^= (key >>> 56) & 0xFF;
        hash *= 0x100000001b3L;

        return (int) (hash ^ (hash >>> 32));
    }

    private static int nextPowerOfTwo(int n) {
        if (n <= 1) return 1;
        n--;
        n |= n >>> 1;
        n |= n >>> 2;
        n |= n >>> 4;
        n |= n >>> 8;
        n |= n >>> 16;
        return n + 1;
    }

    // Утилиты и статистика

    public int size() {
        return size;
    }

    public int maxSize() {
        return maxSize;
    }

    public int capacity() {
        return capacity;
    }

    public long evictionCount() {
        return evictionCount;
    }

    public double hitRate() {
        long totalAccesses = totalProbes;
        if (totalAccesses == 0) return 0.0;
        return 1.0 - ((double) evictionCount / totalAccesses);
    }

    public String getStats() {
        return String.format(
            "LFU Cache Stats: size=%d/%d, capacity=%d, evictions=%d, hitRate=%.2f%%, avgPSL=%.2f, maxPSL=%d",
            size, maxSize, capacity, evictionCount, hitRate() * 100,
            size > 0 ? (double) totalProbes / size : 0.0, maxPsl
        );
    }
}