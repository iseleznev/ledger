package org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.writer;

import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.transformer.RingBufferDataTransformer;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.RingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.processor.RingBufferProcessor;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.locks.LockSupport;

public class PipelineSWSRRingBufferWriter implements RingBufferWriter {

    private final RingBufferProcessor firstPipelineProcessor;

    public PipelineSWSRRingBufferWriter(RingBufferProcessor firstPipelineProcessor) {
        this.firstPipelineProcessor = firstPipelineProcessor;
    }

//    public PipelineSWSRRingBufferWriter configureFirstPipelineProcessor(RingBufferProcessor firstPipelineProcessor) {
//        this.firstPipelineProcessor = firstPipelineProcessor;
//        return this;
//    }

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
        long recordSize = dataTransformer.targetRecordSize();

        for (int attempt = 0; attempt < maxAttempts; attempt++) {

            long currentStampOffset = ringBufferHandler.acquireWriteOffset();
            long nextStampOffset = (currentStampOffset + recordSize) % ringBufferHandler.getBufferSize();
            long currentPipelineProcessOffset = firstPipelineProcessor.processOffset();
//            final long currentProcessOffset = ringBufferHandler.getProcessOffset();

            final long bufferSize = ringBufferHandler.getBufferSize();
            final long halfBufferSize = bufferSize / 2;

            long availableSize;
            if (currentStampOffset > currentPipelineProcessOffset) {
                availableSize = currentStampOffset < halfBufferSize
                    ? halfBufferSize - currentStampOffset
                    : bufferSize - currentStampOffset;
            } else if (currentPipelineProcessOffset > currentStampOffset) {
                availableSize = currentPipelineProcessOffset - currentStampOffset;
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

           final long transformed = dataTransformer.transformData(
               sourceMemorySegment,
               ringBufferHandler.memorySegment(),
               sourceOffset,
               currentPipelineProcessOffset,
               availableSize,
               walSequenceId,
               snapshotId
           );

            if (ringBufferHandler.walSequenceIdNeeded()
                && currentPipelineProcessOffset >= halfBufferSize
                && nextStampOffset <= halfBufferSize
                && availableSize > 0
            ) {
                final long bufferStartSequenceId = ringBufferHandler.getWalSequenceId();
                final long bufferStartEntriesAhead = nextStampOffset / dataTransformer.targetRecordSize();
                if (bufferStartSequenceId < bufferStartEntriesAhead) {
                    throw new IllegalStateException("Buffer start wal sequence id is less than entries count in the buffer for buffer start sequence id = " + bufferStartSequenceId + ", entries count ahead = " + bufferStartEntriesAhead);
                }
                ringBufferHandler.setWalSequenceId(walSequenceId - bufferStartEntriesAhead);
            }

            if (ringBufferHandler.snapshotIdNeeded()) {
                ringBufferHandler.setSnapshotId(snapshotId);
            }
            ringBufferHandler.releaseWriteOffset(nextStampOffset);

            return transformed;
        }

        return 0;
    }
}
