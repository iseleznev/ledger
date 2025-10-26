package org.seleznyov.iyu.kfin.ledgerservice.core.actor;

import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

/**
 * Event loop for MWSR (Multiple Writer Single Reader) ring buffer using Memory Segment approach.
 * Minimal GC pressure design - no allocations in hot path.
 */
public class PartitionActorWorker implements Runnable {

    private static final VarHandle RUNNING_VAR_HANDLE;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            RUNNING_VAR_HANDLE = lookup.findVarHandle(
                PartitionActorWorker.class, "running", boolean.class);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final PartitionActor partitionActor;

    private final int maxIdleSpins;
    private final long parkNanos;

    private boolean running;

    public PartitionActorWorker(LedgerConfiguration ledgerConfiguration, PartitionActor partitionActor) {
        this.partitionActor = partitionActor;
        maxIdleSpins = ledgerConfiguration.partitionActor().maxIdleSpins();
        parkNanos = ledgerConfiguration.partitionActor().parkNanos();
    }

    @Override
    public void run() {
        RUNNING_VAR_HANDLE.setRelease(this, true);

        int idleSpins = 0;
        long processed;

        while ((boolean) RUNNING_VAR_HANDLE.getAcquire(this)) {
            processed = partitionActor.processActor();

            if (processed > 0) {
                idleSpins = 0;
            } else {
                idleSpins++;
                handleIdle(idleSpins);
            }
        }
    }

    public void stop() {
        RUNNING_VAR_HANDLE.setRelease(this, false);
    }

    public boolean isRunning() {
        return (boolean) RUNNING_VAR_HANDLE.getAcquire(this);
    }

    private void handleIdle(int idleSpins) {
        if (idleSpins < maxIdleSpins) {
            Thread.onSpinWait();
        } else {
            LockSupport.parkNanos(parkNanos);
        }
    }
}
