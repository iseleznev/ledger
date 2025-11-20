package org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.AdaptiveBufferManager;
import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.DefaultRingBufferMetrics;
import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.RingBufferMetrics;
import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.RingBufferMetricsCollector;
import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.RecommendedEventLoopDistributeStrategy;
import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.RingBufferDefinition;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure.BackpressureManager;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.PipelineSWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.SWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow.GuaranteedWriter;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow.OverflowDrainWorker;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.overflow.OverflowQueue;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.EventLoopRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.PipelineRingBufferProcessor;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.worker.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Holder для управления pipeline из ring buffers.
 * Содержит все ring buffers, их handlers, processors, workers и event loops.
 * Управляет жизненным циклом: initialize() -> start() -> stop()
 */
public class PipelineHolder implements Pipeline {

    private static final Logger log = LoggerFactory.getLogger(PipelineHolder.class);

    // Configuration
    private final RingBufferDefinition firstDefinition;
    private final LedgerConfiguration configuration;

    // Memory management
    // Ring buffer components indexed by definition.index()
    private RingBufferHandler[] handlers;
    private Runnable[] workers;
    private RingBufferMetrics[] metrics;
    private Thread[] workerThreads;
    private long[] bufferSizes;
    private long[] batchSizes;
    private final List<Thread> threads = new ArrayList<>();
    private int maxDefinitionIndex;

    // Synchronization for resizing and batch adaptation
    private final Object resizeLock = new Object();
    private final Object batchAdaptLock = new Object();

    // Metrics and adaptive management
    private RingBufferMetricsCollector metricsCollector;
    private AdaptiveBufferManager adaptiveManager;
    private final boolean enableMetrics;
    private final boolean enableAdaptation;
    private final AtomicInteger bufferCounter = new AtomicInteger(0);

    // Backpressure and overflow management
    private BackpressureManager backpressureManager;
    private OverflowQueue[] overflowQueues;
    private GuaranteedWriter[] guaranteedWriters;
    private OverflowDrainWorker[] drainWorkers;
    private Arena[] arenas;
    private final boolean enableBackpressure;
    private final boolean enableOverflow;
    private final long overflowQueueCapacity;

    // State
    private boolean initialized = false;
    private boolean started = false;

    private int additiveHandlerIndex;

    /**
     * Создает holder для pipeline с полной настройкой.
     *
     * @param firstDefinition       первая дефиниция в цепочке ring buffers
     * @param configuration         конфигурация
     * @param enableMetrics         включить сбор метрик
     * @param enableAdaptation      включить адаптивное управление буферами
     * @param enableBackpressure    включить управление backpressure
     * @param enableOverflow        включить overflow queue для гарантии zero data loss
     * @param overflowQueueCapacity емкость overflow queue (количество записей)
     */
    public PipelineHolder(
        RingBufferDefinition firstDefinition,
        LedgerConfiguration configuration,
        boolean enableMetrics,
        boolean enableAdaptation,
        boolean enableBackpressure,
        boolean enableOverflow,
        long overflowQueueCapacity
    ) {
        this.firstDefinition = firstDefinition;
        this.configuration = configuration;
        this.enableMetrics = enableMetrics;
        this.enableAdaptation = enableAdaptation;
        this.enableBackpressure = enableBackpressure;
        this.enableOverflow = enableOverflow;
        this.overflowQueueCapacity = overflowQueueCapacity;
    }

    @Override
    public void initialize() {
        if (initialized) {
            throw new IllegalStateException("Pipeline already initialized");
        }

        log.debug("Initializing pipeline...");

        // Calculate max definition index для размера массивов
        this.maxDefinitionIndex = calculateMaxDefinitionIndex(firstDefinition);
        int extendableArraySize = calculateExtendableDefinitionIndex(firstDefinition) + 1;

        // Initialize arrays
        this.handlers = new RingBufferHandler[extendableArraySize];
        this.additiveHandlerIndex = maxDefinitionIndex + 1;
        this.workers = new RingBufferProcessWorker<?>[extendableArraySize];
        this.metrics = new RingBufferMetrics[extendableArraySize];
        this.workerThreads = new Thread[extendableArraySize];
        this.bufferSizes = new long[extendableArraySize];
        this.batchSizes = new long[extendableArraySize];
        this.arenas = new Arena[extendableArraySize];

        // Initialize backpressure and overflow arrays if enabled
        if (enableBackpressure || enableOverflow) {
            this.overflowQueues = new OverflowQueue[extendableArraySize];
            this.guaranteedWriters = new GuaranteedWriter[extendableArraySize];
            this.drainWorkers = new OverflowDrainWorker[extendableArraySize];
        }

        log.debug("Initialized arrays for {} ring buffers (max index: {})", extendableArraySize, maxDefinitionIndex);

        // Initialize metrics collector if enabled
        if (enableMetrics) {
            this.metricsCollector = new RingBufferMetricsCollector(1000); // Update every 1 second
            log.debug("Created metrics collector");
        }

        // Initialize adaptive manager if enabled
        if (enableAdaptation && metricsCollector != null) {
            this.adaptiveManager = new AdaptiveBufferManager(metricsCollector, 5000); // Adapt every 5 seconds
            log.debug("Created adaptive buffer manager");
        }

        // Traverse the definition graph and create all components
        createComponents(firstDefinition);

        initialized = true;
        int bufferCount = countNonNullElements(handlers);
        log.debug("Pipeline initialized successfully with {} buffers", bufferCount);
    }

    /**
     * Рекурсивно вычисляет максимальный индекс в графе definitions.
     */
    private int calculateMaxDefinitionIndex(RingBufferDefinition definition) {
        if (definition == null) {
            return -1;
        }

        int maxIndex = definition.index();

        // Check all previous definitions
        for (RingBufferDefinition prevDef : definition.previousDefinitions()) {
            maxIndex = Math.max(maxIndex, calculateMaxDefinitionIndex(prevDef));
        }

        // Check all next definitions
        for (RingBufferDefinition nextDef : definition.nextDefinitions()) {
            maxIndex = Math.max(maxIndex, calculateMaxDefinitionIndex(nextDef));
        }

        return maxIndex;
    }

    private int calculateExtendableDefinitionIndex(RingBufferDefinition definition) {
        if (definition == null) {
            return -1;
        }

        // LinkedList для обхода графа в ширину (BFS)
        LinkedList<RingBufferDefinition> queue = new LinkedList<>();
        // Set для отслеживания посещенных узлов
        Set<Integer> visited = new HashSet<>();
        // Счетчик definitions с учетом дополнительных handlers/processors
        int count = 0;

        queue.add(definition);

        while (!queue.isEmpty()) {
            RingBufferDefinition current = queue.poll();

            // Пропускаем уже посещенные узлы
            if (visited.contains(current.index())) {
                continue;
            }

            visited.add(current.index());

            // Добавляем 1 для текущей definition
            count += 1;

            // Добавляем 1 если nextDefinitions().size() > 1
            if (current.nextDefinitions().size() > 1) {
                count += 1;
            }

            // Добавляем 1 если previousDefinitions().size() > 1
            if (current.previousDefinitions().size() > 1) {
                count += 1;
            }

            // Добавляем все previous definitions в очередь
            for (RingBufferDefinition prevDef : current.previousDefinitions()) {
                if (!visited.contains(prevDef.index())) {
                    queue.add(prevDef);
                }
            }

            // Добавляем все next definitions в очередь
            for (RingBufferDefinition nextDef : current.nextDefinitions()) {
                if (!visited.contains(nextDef.index())) {
                    queue.add(nextDef);
                }
            }
        }

        return count;
    }

    /**
     * Подсчитывает количество не-null элементов в массиве.
     */
    private int countNonNullElements(Object[] array) {
        int count = 0;
        for (Object element : array) {
            if (element != null) {
                count++;
            }
        }
        return count;
    }

    @Override
    public void start() {
        if (!initialized) {
            throw new IllegalStateException("Pipeline not initialized");
        }
        if (started) {
            throw new IllegalStateException("Pipeline already started");
        }

        log.info("Starting pipeline...");

        // Start metrics collection if enabled
        if (metricsCollector != null) {
            metricsCollector.start();
            log.debug("Started metrics collector");
        }

        // Start adaptive management if enabled
        if (adaptiveManager != null) {
            adaptiveManager.start();
            log.debug("Started adaptive buffer manager");
        }

        // Start all workers in separate threads
        int threadIndex = 0;
        for (int i = 0; i < workers.length; i++) {
            Runnable worker = workers[i];
            if (worker != null) {
                String threadName = "Pipeline-Worker-" + threadIndex++;
                Thread thread = new Thread(worker, threadName);
                threads.add(thread);
                workerThreads[i] = thread;
                thread.start();
                log.debug("Started worker thread: {}", threadName);
            }
        }

        started = true;
        log.info("Pipeline started successfully with {} worker threads", threads.size());
    }

    @Override
    public void stop() {
        if (!started) {
            log.warn("Pipeline not started, nothing to stop");
            return;
        }

        log.info("Stopping pipeline...");

        // Stop adaptive management if enabled
        if (adaptiveManager != null) {
            adaptiveManager.stop();
            log.debug("Stopped adaptive buffer manager");
        }

        // Stop metrics collection if enabled
        if (metricsCollector != null) {
            metricsCollector.logMetrics(); // Log final metrics
            metricsCollector.stop();
            log.debug("Stopped metrics collector");
        }

        // Stop all workers
        for (int i = 0; i < workers.length; i++) {
            Runnable worker = workers[i];
            if (worker != null) {
                ((RingBufferProcessorWorker) worker).stop();
            }
        }

        // Wait for all threads to complete
        for (Thread thread : threads) {
            try {
                thread.join(5000);
                if (thread.isAlive()) {
                    log.warn("Thread {} did not stop within timeout", thread.getName());
                }
            } catch (InterruptedException e) {
                log.warn("Interrupted while waiting for thread {} to stop", thread.getName(), e);
                Thread.currentThread().interrupt();
            }
        }

        // Close arena and free memory
        for (Arena arena : arenas) {
            if (arena != null) {
                arena.close();
            }
        }

        started = false;
        log.info("Pipeline stopped");
    }

    /**
     * Итеративно создает компоненты для всех дефиниций в графе.
     * Использует топологическую сортировку для учета зависимостей между buffers.
     */
    private void createComponents(RingBufferDefinition definition) {
        if (definition == null) {
            return;
        }

        // LinkedList для обхода графа в ширину (BFS)
        final LinkedList<RingBufferDefinition> queue = new LinkedList<>();
        // Set для отслеживания посещенных узлов
        final Set<Integer> visited = new HashSet<>();
        // Map для отслеживания количества необработанных зависимостей (previous definitions)
        final Map<Integer, Integer> inDegree = new HashMap<>();

        // Первый проход: собираем все узлы и вычисляем in-degree (количество зависимостей)
        LinkedList<RingBufferDefinition> allNodes = new LinkedList<>();
        collectAllNodes(definition, allNodes, visited);

        // Вычисляем in-degree для каждого узла
        visited.clear();
        for (RingBufferDefinition node : allNodes) {
            inDegree.put(node.index(), node.previousDefinitions().size());
        }

        // Добавляем в очередь все узлы без зависимостей (in-degree == 0)
        for (RingBufferDefinition node : allNodes) {
            if (inDegree.get(node.index()) == 0) {
                queue.add(node);
            }
        }

        // Обрабатываем узлы в топологическом порядке
        while (!queue.isEmpty()) {
            RingBufferDefinition current = queue.poll();

            // Пропускаем уже созданные компоненты
            if (handlers[current.index()] != null) {
                // Уменьшаем in-degree для всех next definitions
                for (RingBufferDefinition nextDef : current.nextDefinitions()) {
                    int degree = inDegree.get(nextDef.index()) - 1;
                    inDegree.put(nextDef.index(), degree);
                    if (degree == 0) {
                        queue.add(nextDef);
                    }
                }
                continue;
            }

            // Создаем компоненты для текущей дефиниции
            createComponentsForDefinition(current);

            // Добавляем в очередь next definitions, у которых выполнены все зависимости
            for (RingBufferDefinition nextDef : current.nextDefinitions()) {
                int degree = inDegree.get(nextDef.index()) - 1;
                inDegree.put(nextDef.index(), degree);
                if (degree == 0) {
                    queue.add(nextDef);
                }
            }
        }
    }

    /**
     * Собирает все узлы из графа дефиниций (BFS обход).
     */
    private void collectAllNodes(
        RingBufferDefinition definition,
        LinkedList<RingBufferDefinition> allNodes,
        Set<Integer> visited
    ) {
        if (definition == null || visited.contains(definition.index())) {
            return;
        }

        LinkedList<RingBufferDefinition> queue = new LinkedList<>();
        queue.add(definition);

        while (!queue.isEmpty()) {
            RingBufferDefinition current = queue.poll();

            if (visited.contains(current.index())) {
                continue;
            }

            visited.add(current.index());
            allNodes.add(current);

            // Добавляем все previous definitions
            for (RingBufferDefinition prevDef : current.previousDefinitions()) {
                if (!visited.contains(prevDef.index())) {
                    queue.add(prevDef);
                }
            }

            // Добавляем все next definitions
            for (RingBufferDefinition nextDef : current.nextDefinitions()) {
                if (!visited.contains(nextDef.index())) {
                    queue.add(nextDef);
                }
            }
        }
    }

    /**
     * Создает компоненты (handler, worker) для конкретной дефиниции.
     */
    private void createComponentsForDefinition(RingBufferDefinition definition) {
        if (definition == null) {
            return;
        }
        if (definition.previousDefinitions().size() > 1) {
            createMWSRComponents(definition);
        } else if (definition.ringBufferProcessor() instanceof PipelineRingBufferProcessor) {
            createPipelineSWSRComponents(definition);
        } else {
            createSWSRComponents(definition);
        }
    }

    /**
     * Регистрирует метрики для буфера.
     */
    private void registerMetrics(
        RingBufferDefinition definition,
        RingBufferHandler handler,
        long bufferSize
    ) {
        if (!enableMetrics || metricsCollector == null) {
            return;
        }

        String bufferName = "buffer-" + bufferCounter.getAndIncrement();
        DefaultRingBufferMetrics bufferMetrics = new DefaultRingBufferMetrics(
            handler,
            bufferSize,
            definition.recordSize()
        );

        metrics[definition.index()] = bufferMetrics;
        metricsCollector.register(bufferName, bufferMetrics);

        log.debug("Registered metrics for buffer: {}", bufferName);

        // Register adaptation callback if enabled
        if (enableAdaptation && adaptiveManager != null) {
            registerAdaptationCallback(bufferName, definition, bufferSize);
        }
    }

    /**
     * Регистрирует callback для адаптивного изменения размера буфера.
     */
    private void registerAdaptationCallback(
        String bufferName,
        RingBufferDefinition definition,
        long initialSize
    ) {
        adaptiveManager.registerBuffer(
            bufferName,
            initialSize,
            (name, oldSize, newSize) -> {
                try {
                    log.info("Buffer {} adaptation triggered: {} -> {} bytes (utilization-based)",
                        name, oldSize, newSize);

                    // Resize the buffer
                    resizeBuffer(definition, newSize);

                    log.info("Successfully resized buffer {} from {} to {} bytes", name, oldSize, newSize);
                } catch (Exception e) {
                    log.error("Failed to resize buffer {}: {}", name, e.getMessage(), e);
                }
            }
        );

        log.debug("Registered adaptation callback for buffer: {}", bufferName);
    }

    /**
     * Изменяет размер буфера в runtime.
     * ВАЖНО: Операция потенциально может привести к потере данных, находящихся в буфере!
     *
     * @param definition дефиниция буфера
     * @param newSize    новый размер буфера в байтах
     */
    private void resizeBuffer(RingBufferDefinition definition, long newSize) {
        synchronized (resizeLock) {
            if (!started) {
                log.warn("Pipeline not started, cannot resize buffer");
                return;
            }

            log.info("Starting buffer resize for definition: {} -> {} bytes",
                bufferSizes[definition.index()], newSize);

            // 1. Stop the worker
            final Runnable worker = workers[definition.index()];
            final Thread workerThread = workerThreads[definition.index()];

            if (worker == null || workerThread == null) {
                log.warn("Worker or thread not found for definition, skipping resize");
                return;
            }

            // Stop worker based on its type
            ((RingBufferProcessorWorker) worker).stop();

            // Wait for thread to complete
            try {
                workerThread.join(5000);
                if (workerThread.isAlive()) {
                    log.warn("Worker thread did not stop within timeout during resize");
                    workerThread.interrupt();
                }
            } catch (InterruptedException e) {
                log.warn("Interrupted while waiting for worker to stop during resize", e);
                Thread.currentThread().interrupt();
                return;
            }

            final int index = definition.index();

            // 2. Remove old thread from lists
            threads.remove(workerThread);
            workerThreads[index] = null;

            // 3. Recreate components with new size based on ring buffer type
            final Arena newArena = Arena.ofShared();

            handlers[index].resizeBuffer(newArena, newSize);
            this.arenas[index] = newArena;
            bufferSizes[index] = newSize;

            // 4. Start new worker in new thread
            final Runnable newWorker = workers[index];
            if (newWorker != null) {
                final String threadName = "Pipeline-Worker-Resized-" + System.currentTimeMillis();
                final Thread newThread = new Thread(newWorker, threadName);
                threads.add(newThread);
                workerThreads[index] = newThread;
                newThread.start();
                log.info("Started new worker thread after resize: {}", threadName);
            } else {
                log.error("Failed to create new worker during resize");
            }

            log.info("Buffer resize completed for definition");
        }
    }

    /**
     * Адаптивно изменяет размер батча для обработки.
     * ПРАВИЛО: если batch > 25% buffer → автоматически увеличивает buffer.
     *
     * @param definition   дефиниция буфера
     * @param newBatchSize новый размер батча в байтах
     */
    private void adaptBatchSize(RingBufferDefinition definition, int newBatchSize) {
        synchronized (batchAdaptLock) {
            if (!started) {
                log.warn("Pipeline not started, cannot adapt batch size");
                return;
            }

            long currentBufferSize = bufferSizes[definition.index()];
            long currentBatchSize = batchSizes[definition.index()];

            if (currentBufferSize == 0 || currentBatchSize == 0) {
                log.warn("Buffer or batch size not found for definition, skipping batch adaptation");
                return;
            }

            log.info("Starting batch size adaptation for definition: {} -> {} bytes",
                currentBatchSize, newBatchSize);

            // ПРАВИЛО: если batch > 25% buffer → resize buffer
            double batchToBufferRatio = (double) newBatchSize / currentBufferSize;

            if (batchToBufferRatio > 0.25) {
                // Batch слишком большой для текущего буфера
                // Увеличиваем buffer так, чтобы batch был ровно 25%
                long requiredBufferSize = newBatchSize * 4; // newBatchSize = 25% от requiredBufferSize

                log.info("Batch size {} exceeds 25% of buffer {} (ratio: {:.2f}), resizing buffer to {} bytes",
                    newBatchSize, currentBufferSize, batchToBufferRatio * 100, requiredBufferSize);

                // Сначала увеличиваем buffer
                resizeBuffer(definition, requiredBufferSize);

                // После resize buffer currentBufferSize обновлен в resizeBuffer()
                currentBufferSize = bufferSizes[definition.index()];
            }

            // Получаем worker и устанавливаем новый batch size
            Runnable worker = workers[definition.index()];
            if (worker == null) {
                log.warn("Worker not found for definition, skipping batch size update");
                return;
            }

            // Устанавливаем новый batch size в зависимости от типа worker

            ((RingBufferProcessorWorker) worker).setBatchSize(newBatchSize);

            // Обновляем отслеживаемый размер батча
            batchSizes[definition.index()] = newBatchSize;

            log.info("Successfully adapted batch size to {} bytes (buffer: {} bytes, ratio: {:.2f}%)",
                newBatchSize, currentBufferSize, (double) newBatchSize / currentBufferSize * 100);
        }
    }

    private void createMWSRComponents(RingBufferDefinition definition) {
        MWSRRingBufferHandler ringBufferHandler;
        if (handlers[definition.index()] == null) {
            final Arena arena = Arena.ofShared();
            arenas[definition.index()] = arena;
            ringBufferHandler = new MWSRRingBufferHandler(arena, definition.bufferSize(), true, true);
            handlers[definition.index()] = ringBufferHandler;
        } else {
            ringBufferHandler = (MWSRRingBufferHandler) handlers[definition.index()];
        }
        createComponents(definition, ringBufferHandler.memorySegment(), ringBufferHandler);
    }

    private void createSWSRComponents(RingBufferDefinition definition) {
        SWSRRingBufferHandler ringBufferHandler;
        if (handlers[definition.index()] == null) {
            final Arena arena = Arena.ofShared();
            arenas[definition.index()] = arena;
            ringBufferHandler = new SWSRRingBufferHandler(arena, definition.bufferSize(), true, true);
            handlers[definition.index()] = ringBufferHandler;
        } else {
            ringBufferHandler = (SWSRRingBufferHandler) handlers[definition.index()];
        }
        createComponents(definition, ringBufferHandler.memorySegment(), ringBufferHandler);
    }

    private void createPipelineSWSRComponents(RingBufferDefinition definition) {
        PipelineSWSRRingBufferHandler ringBufferHandler;
        if (handlers[definition.index()] == null) {
            final Arena arena = Arena.ofShared();
            arenas[definition.index()] = arena;
            ringBufferHandler = new PipelineSWSRRingBufferHandler(arena, definition.bufferSize(), definition.ringBufferProcessor(), true, true);
            handlers[definition.index()] = ringBufferHandler;
        } else {
            ringBufferHandler = (PipelineSWSRRingBufferHandler) handlers[definition.index()];
        }
        createComponents(definition, ringBufferHandler.memorySegment(), ringBufferHandler);
    }

    private void createComponents(RingBufferDefinition definition, MemorySegment memorySegment, RingBufferHandler ringBufferHandler) {
        if (definition.nextDefinitions().size() == 1) {
            final int nextIndex = definition.nextDefinitions().getFirst().index();
            if (handlers[nextIndex] == null) {
                final Arena nextArena = Arena.ofShared();
                arenas[nextIndex] = nextArena;
                if (definition.nextDefinitions().getFirst().ringBufferProcessor() instanceof PipelineRingBufferProcessor) {
                    final PipelineSWSRRingBufferHandler nextRingBufferHandler = new PipelineSWSRRingBufferHandler(nextArena, definition.nextDefinitions().getFirst().bufferSize(), definition.nextDefinitions().getFirst().ringBufferProcessor(), true, true);
                    handlers[nextIndex] = nextRingBufferHandler;
                } else {
                    final SWSRRingBufferHandler nextRingBufferHandler = new SWSRRingBufferHandler(nextArena, definition.nextDefinitions().getFirst().bufferSize(), true, true);
                    handlers[nextIndex] = nextRingBufferHandler;
                }
            }
            final DefaultRingBufferMetrics defaultMetrics = new DefaultRingBufferMetrics(ringBufferHandler, definition.bufferSize(), definition.recordSize());
            final RingBufferProcessorWorker processorWorker = new RingBufferProcessorWorker(
                ringBufferHandler,
                handlers[nextIndex],
                definition.ringBufferProcessor(),
                definition.batchSize(),
                definition.recordSize(),
                definition.maxIdleSpins(),
                definition.parkNanos(),
                defaultMetrics,
                definition.metricsCollectionIterations(),
                definition.metricsCollectionIntervalNanos()
            );
            workers[definition.index()] = processorWorker;
            metrics[definition.index()] = defaultMetrics;
            bufferSizes[definition.index()] = definition.bufferSize();
            batchSizes[definition.index()] = definition.batchSize();
            // Register metrics and adaptation
            registerMetrics(definition, ringBufferHandler, definition.bufferSize());
        } else if (definition.nextDefinitions().size() > 1) {
            final RingBufferHandler[] nextHandlers = new RingBufferHandler[definition.nextDefinitions().size()];
            for (int i = 0; i < definition.nextDefinitions().size(); i++) {
                final int nextIndex = definition.nextDefinitions().get(i).index();
                if (handlers[nextIndex] == null) {
                    final Arena nextArena = Arena.ofShared();
                    arenas[nextIndex] = nextArena;
                    if (definition.nextDefinitions().get(i).ringBufferProcessor() instanceof PipelineRingBufferProcessor) {
                        final PipelineSWSRRingBufferHandler nextRingBufferHandler = new PipelineSWSRRingBufferHandler(nextArena, definition.nextDefinitions().get(i).bufferSize(), definition.nextDefinitions().get(i).ringBufferProcessor(), true, true);
                        handlers[nextIndex] = nextRingBufferHandler;
                    } else {
                        final SWSRRingBufferHandler nextRingBufferHandler = new SWSRRingBufferHandler(nextArena, definition.nextDefinitions().get(i).bufferSize(), true, true);
                        handlers[nextIndex] = nextRingBufferHandler;
                    }
                }
                nextHandlers[i] = handlers[nextIndex];
            }

            final Arena eventLoopArena = Arena.ofShared();
            arenas[additiveHandlerIndex] = eventLoopArena;
            final SWSRRingBufferHandler eventLoopRingBufferHandler = new SWSRRingBufferHandler(eventLoopArena, definition.bufferSize(), true, true);
            final EventLoopRingBufferProcessor eventLoopRingBufferProcessor = new EventLoopRingBufferProcessor(configuration.ringBuffer().entries().writeAttempts());

            final DefaultRingBufferMetrics eventLoopDefaultMetrics = new DefaultRingBufferMetrics(eventLoopRingBufferHandler, definition.bufferSize(), definition.recordSize());
            final EventLoopRingBufferProcessorWorker eventLoopProcessorWorker = new EventLoopRingBufferProcessorWorker(
                eventLoopRingBufferHandler,
                nextHandlers,
                eventLoopRingBufferProcessor,
                definition.distributeStrategy() == RecommendedEventLoopDistributeStrategy.STRIPE
                    ? new StripeEventLoopRingBufferSelector()
                    : new HashBasedEventLoopRingBufferSelector(definition.accountIdMsbOffset(), definition.accountIdLsbOffset()),
                definition.batchSize(),
                definition.recordSize(),
                definition.maxIdleSpins(),
                definition.parkNanos(),
                eventLoopDefaultMetrics,
                definition.metricsCollectionIterations(),
                definition.metricsCollectionIntervalNanos()
            );
            workers[additiveHandlerIndex] = eventLoopProcessorWorker;
            metrics[additiveHandlerIndex] = eventLoopDefaultMetrics;
            bufferSizes[additiveHandlerIndex] = definition.bufferSize();
            batchSizes[additiveHandlerIndex] = definition.batchSize();
            additiveHandlerIndex++;
            // Register metrics and adaptation
            registerMetrics(definition, eventLoopRingBufferHandler, definition.bufferSize());

            final DefaultRingBufferMetrics defaultMetrics = new DefaultRingBufferMetrics(ringBufferHandler, definition.bufferSize(), definition.recordSize());
            final RingBufferProcessorWorker processorWorker = new RingBufferProcessorWorker(
                ringBufferHandler,
                eventLoopRingBufferHandler,
                definition.ringBufferProcessor(),
                definition.batchSize(),
                definition.recordSize(),
                definition.maxIdleSpins(),
                definition.parkNanos(),
                defaultMetrics,
                definition.metricsCollectionIterations(),
                definition.metricsCollectionIntervalNanos()
            );
            workers[definition.index()] = processorWorker;
            metrics[definition.index()] = defaultMetrics;
            bufferSizes[definition.index()] = definition.bufferSize();
            batchSizes[definition.index()] = definition.batchSize();
            // Register metrics and adaptation
            registerMetrics(definition, ringBufferHandler, definition.bufferSize());
        } else {
            final DefaultRingBufferMetrics defaultMetrics = new DefaultRingBufferMetrics(ringBufferHandler, definition.bufferSize(), definition.recordSize());
            final RingBufferProcessorWorker processorWorker = new RingBufferProcessorWorker(
                ringBufferHandler,
                null,
                definition.ringBufferProcessor(),
                definition.batchSize(),
                definition.recordSize(),
                definition.maxIdleSpins(),
                definition.parkNanos(),
                defaultMetrics,
                definition.metricsCollectionIterations(),
                definition.metricsCollectionIntervalNanos()
            );
            workers[definition.index()] = processorWorker;
            metrics[definition.index()] = defaultMetrics;
            bufferSizes[definition.index()] = definition.bufferSize();
            batchSizes[definition.index()] = definition.batchSize();
            // Register metrics and adaptation
            registerMetrics(definition, ringBufferHandler, definition.bufferSize());
        }
    }

    // Getters

    /**
     * Получить handler для дефиниции.
     */
    public RingBufferHandler getHandler(RingBufferDefinition definition) {
        return handlers[definition.index()];
    }

    /**
     * Получить первый handler в pipeline.
     */
    public RingBufferHandler getFirstHandler() {
        return handlers[firstDefinition.index()];
    }

    public boolean isInitialized() {
        return initialized;
    }

    public boolean isStarted() {
        return started;
    }

    public int getWorkersCount() {
        return countNonNullElements(workers);
    }

    public int getThreadsCount() {
        return threads.size();
    }

    /**
     * Получить коллектор метрик (может быть null если метрики отключены).
     */
    public RingBufferMetricsCollector getMetricsCollector() {
        return metricsCollector;
    }

    /**
     * Получить менеджер адаптивных буферов (может быть null если адаптация отключена).
     */
    public AdaptiveBufferManager getAdaptiveManager() {
        return adaptiveManager;
    }

    /**
     * Получить метрики конкретного буфера.
     */
    public RingBufferMetrics getMetrics(RingBufferDefinition definition) {
        return metrics[definition.index()];
    }

    /**
     * Получить текущий размер буфера.
     *
     * @param definition дефиниция буфера
     * @return текущий размер буфера в байтах, или null если буфер не найден
     */
    public Long getCurrentBufferSize(RingBufferDefinition definition) {
        return bufferSizes[definition.index()];
    }

    /**
     * Получить текущий размер батча.
     *
     * @param definition дефиниция буфера
     * @return текущий размер батча в байтах, или null если буфер не найден
     */
    public Long getCurrentBatchSize(RingBufferDefinition definition) {
        return batchSizes[definition.index()];
    }

    /**
     * Устанавливает новый размер батча для буфера.
     * ПРАВИЛО: если batch > 25% buffer → автоматически увеличивает buffer.
     * <p>
     * Метод потокобезопасен и может вызываться во время работы pipeline.
     *
     * @param definition   дефиниция буфера
     * @param newBatchSize новый размер батча в байтах
     * @throws IllegalStateException если pipeline не запущен
     */
    public void setBatchSize(RingBufferDefinition definition, int newBatchSize) {
        if (!started) {
            throw new IllegalStateException("Pipeline not started, cannot set batch size");
        }
        adaptBatchSize(definition, newBatchSize);
    }
}
