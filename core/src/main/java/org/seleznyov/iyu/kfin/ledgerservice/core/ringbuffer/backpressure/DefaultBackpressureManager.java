package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.backpressure;

import org.seleznyov.iyu.kfin.ledgerservice.core.metrics.RingBufferMetrics;
import org.seleznyov.iyu.kfin.ledgerservice.core.partition.pipeline.definition.RingBufferDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;

/**
 * Реализация менеджера backpressure по умолчанию.
 * Использует utilization метрики для определения состояния и применения задержек.
 */
public class DefaultBackpressureManager implements BackpressureManager {

    private static final Logger log = LoggerFactory.getLogger(DefaultBackpressureManager.class);

    private static final VarHandle STATE_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            STATE_VAR_HANDLE = lookup.findVarHandle(
                StateHolder.class, "state", BackpressureState.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // Пороги utilization для определения состояния
    private static final double NORMAL_THRESHOLD = 0.60;      // 60%
    private static final double WARNING_THRESHOLD = 0.80;     // 80%
    private static final double CRITICAL_THRESHOLD = 0.95;    // 95%

    // Задержки для разных состояний (в наносекундах)
    private static final long WARNING_DELAY_NANOS = 1_000L;      // 1 микросекунда
    private static final long CRITICAL_DELAY_NANOS = 10_000L;    // 10 микросекунд
    private static final long OVERFLOW_DELAY_NANOS = 100_000L;   // 100 микросекунд

    // Максимальное время ожидания при awaitBackpressureRelief
    private static final long MAX_WAIT_NANOS = 1_000_000_000L;   // 1 секунда

    private final Map<RingBufferDefinition, RingBufferMetrics> metricsMap;
    private final Map<RingBufferDefinition, StateHolder> stateMap;

    private static class StateHolder {

        private volatile BackpressureState state;
        private long lastSuccessTimestamp;
        private long lastFailureTimestamp;
        private long consecutiveFailures;

        StateHolder() {
            this.state = BackpressureState.NORMAL;
            this.lastSuccessTimestamp = System.nanoTime();
            this.lastFailureTimestamp = 0;
            this.consecutiveFailures = 0;
        }
    }

    public DefaultBackpressureManager(
        Map<RingBufferDefinition, RingBufferMetrics> metricsMap
    ) {
        this.metricsMap = metricsMap;
        this.stateMap = new ConcurrentHashMap<>();

        // Инициализация состояний для всех буферов
        metricsMap.keySet().forEach(def -> stateMap.put(def, new StateHolder()));
    }

    @Override
    public boolean canProcess(RingBufferDefinition definition) {
        BackpressureState state = updateAndGetState(definition);

        // Всегда разрешаем обработку, но с потенциальными задержками
        // Полный PAUSE только через awaitBackpressureRelief
        return true;
    }

    @Override
    public void awaitBackpressureRelief(RingBufferDefinition definition) throws InterruptedException {
        long startWaitTime = System.nanoTime();

        while (true) {
            BackpressureState state = updateAndGetState(definition);

            // Выходим из ожидания если состояние улучшилось
            if (state == BackpressureState.NORMAL || state == BackpressureState.WARNING) {
                long waitDuration = System.nanoTime() - startWaitTime;
                log.info("Backpressure relief for {}, waited {} ms",
                    ("buffer-" + definition.index()), waitDuration / 1_000_000);
                return;
            }

            // Проверка timeout
            long elapsed = System.nanoTime() - startWaitTime;
            if (elapsed > MAX_WAIT_NANOS) {
                log.warn("Backpressure relief timeout for {} after {} ms, forcing continue",
                    ("buffer-" + definition.index()), elapsed / 1_000_000);
                return;
            }

            // Пауза перед следующей проверкой
            if (Thread.interrupted()) {
                throw new InterruptedException("Interrupted while waiting for backpressure relief");
            }

            LockSupport.parkNanos(10_000_000L); // 10ms между проверками
        }
    }

    @Override
    public void recordSuccess(RingBufferDefinition definition) {
        StateHolder holder = stateMap.get(definition);
        if (holder != null) {
            holder.lastSuccessTimestamp = System.nanoTime();
            holder.consecutiveFailures = 0;
        }
    }

    @Override
    public void recordFailure(RingBufferDefinition definition) {
        StateHolder holder = stateMap.get(definition);
        if (holder != null) {
            holder.lastFailureTimestamp = System.nanoTime();
            holder.consecutiveFailures++;

            if (holder.consecutiveFailures > 100) {
                log.warn("Buffer {} has {} consecutive write failures",
                    ("buffer-" + definition.index()), holder.consecutiveFailures);
            }
        }
    }

    @Override
    public BackpressureState getState(RingBufferDefinition definition) {
        return updateAndGetState(definition);
    }

    @Override
    public void applyBackpressureDelay(RingBufferDefinition definition) {
        BackpressureState state = getState(definition);

        switch (state) {
            case NORMAL:
                // Нет задержки
                break;
            case WARNING:
                Thread.onSpinWait();
                break;
            case CRITICAL:
                LockSupport.parkNanos(CRITICAL_DELAY_NANOS);
                break;
            case OVERFLOW:
                LockSupport.parkNanos(OVERFLOW_DELAY_NANOS);
                break;
        }
    }

    @Override
    public void reset(RingBufferDefinition definition) {
        StateHolder holder = stateMap.get(definition);
        if (holder != null) {
            STATE_VAR_HANDLE.setRelease(holder, BackpressureState.NORMAL);
            holder.consecutiveFailures = 0;
            log.info("Backpressure state reset for {}", ("buffer-" + definition.index()));
        }
    }

    /**
     * Обновляет и возвращает текущее состояние на основе метрик.
     */
    private BackpressureState updateAndGetState(RingBufferDefinition definition) {
        RingBufferMetrics metrics = metricsMap.get(definition);
        if (metrics == null) {
            return BackpressureState.NORMAL;
        }

        double utilization = metrics.getUtilization();
        BackpressureState newState = determineState(utilization);

        // Обновляем состояние
        StateHolder holder = stateMap.get(definition);
        if (holder != null) {
            BackpressureState oldState = (BackpressureState) STATE_VAR_HANDLE.getAndSet(holder, newState);

            // Логирование изменения состояния
            if (oldState != newState) {
                log.info("Backpressure state changed for {}: {} -> {} (utilization: {:.2f}%)",
                    ("buffer-" + definition.index()), oldState, newState, utilization * 100);
            }
        }

        return newState;
    }

    /**
     * Определяет состояние backpressure на основе utilization.
     */
    private BackpressureState determineState(double utilization) {
        if (utilization < NORMAL_THRESHOLD) {
            return BackpressureState.NORMAL;
        } else if (utilization < WARNING_THRESHOLD) {
            return BackpressureState.WARNING;
        } else if (utilization < CRITICAL_THRESHOLD) {
            return BackpressureState.CRITICAL;
        } else {
            return BackpressureState.OVERFLOW;
        }
    }
}