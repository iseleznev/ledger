package org.seleznyov.iyu.kfin.ledgerservice.core.snapshot;

import com.sun.nio.file.ExtendedOpenOption;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.SnapshotHashTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;
import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.SnapshotOffsetConstants.*;
import static org.seleznyov.iyu.kfin.ledgerservice.core.utils.PartitionUtils.partitionNumber;

public class SnapshotWriter {

    private static final Logger log = LoggerFactory.getLogger(SnapshotWriter.class);

//    private static final VarHandle WAL_SEQUENCE_ID_VAR_HANDLE;
//    private static final VarHandle WAL_FILE_OFFSET_VAR_HANDLE;
//
//    static {
//        try {
//            MethodHandles.Lookup lookup = MethodHandles.lookup();
//            WAL_SEQUENCE_ID_VAR_HANDLE = lookup.findVarHandle(
//                WalWriter.class, "walSequenceId", long.class);
//            WAL_FILE_OFFSET_VAR_HANDLE = lookup.findVarHandle(
//                WalWriter.class, "walFileOffset", long.class);
//        } catch (Exception e) {
//            throw new ExceptionInInitializerError(e);
//        }
//    }

    private static final long WAL_MAGIC_PREFIX = 0x4C4447525368574CL; // "LDGRSNWL"

    private static final long WAL_MAGIC_PREFIX_OFFSET = 0;
    private static final ValueLayout.OfLong WAL_MAGIC_TYPE = ValueLayout.JAVA_LONG;

    private static final long WAL_SEQUENCE_ID_OFFSET = WAL_MAGIC_PREFIX_OFFSET + WAL_MAGIC_TYPE.byteSize();
    private static final ValueLayout.OfLong WAL_SEQUENCE_ID_TYPE = ValueLayout.JAVA_LONG;

    private static final long ENTRY_RECORD_SIZE_OFFSET = WAL_SEQUENCE_ID_OFFSET + WAL_SEQUENCE_ID_TYPE.byteSize();
    private static final ValueLayout.OfLong ENTRY_RECORD_SIZE_TYPE = ValueLayout.JAVA_LONG;

    private static final long WAL_BATCH_ENTRIES_COUNT_OFFSET = ENTRY_RECORD_SIZE_OFFSET + ENTRY_RECORD_SIZE_TYPE.byteSize();
    private static final ValueLayout.OfLong WAL_BATCH_ENTRIES_COUNT_TYPE = ValueLayout.JAVA_LONG;

    private static final long HEADER_RAW_SIZE = WAL_BATCH_ENTRIES_COUNT_OFFSET + WAL_BATCH_ENTRIES_COUNT_TYPE.byteSize();
    private static final long HEADER_SIZE = (HEADER_RAW_SIZE + CPU_CACHE_LINE_SIZE - 1) & -CPU_CACHE_LINE_SIZE;
    private static final byte[] HEADER_PADDING = new byte[64 - (int) HEADER_SIZE];

    private static final long CHECKPOINT_SEQUENCE_ID_OFFSET = 0;
    private static final ValueLayout.OfLong CHECKPOINT_SEQUENCE_ID_TYPE = ValueLayout.JAVA_LONG;

    private static final long CHECKPOINT_WAL_FILE_SIZE_OFFSET = CHECKPOINT_SEQUENCE_ID_OFFSET + CHECKPOINT_SEQUENCE_ID_TYPE.byteSize();
    private static final ValueLayout.OfLong CHECKPOINT_WAL_FILE_SIZE_TYPE = ValueLayout.JAVA_LONG;

    private static final long CHECKPOINT_RAW_SIZE = CHECKPOINT_WAL_FILE_SIZE_OFFSET + CHECKPOINT_WAL_FILE_SIZE_TYPE.byteSize();
    private static final long CHECKPOINT_SIZE = (CHECKPOINT_RAW_SIZE + CPU_CACHE_LINE_SIZE - 1) & -CPU_CACHE_LINE_SIZE;
    private static final byte[] CHECKPOINT_PADDING = new byte[64 - (int) CHECKPOINT_SIZE];

    private final Path walDirectory;
    private final Path[] indexFilePaths;
    private final int partitionNumber;
    private long walSequenceId = 0;
    //    private long walFileOffset[];
    private long walFileOffset;
    private SnapshotIndexPageHolder[] hashTableHolder;
    private boolean[] pagesUpdated;
    private final ByteBuffer writeBuffer;
    //    private final ByteBuffer[] writeBuffers;
    private String baseFilename;
    private String walFilename;
    private String checkpointFilename;
    private FileChannel walFileChannel;
    private FileChannel[] indexFileChannels;
    private FileChannel checkpointFileChannel;
    private volatile boolean isOpen = false;
    private final LedgerConfiguration ledgerConfiguration;
    private final long maxFileSize;
    private final Arena arena;

//    private long sequenceId = 0;

    public SnapshotWriter(
        LedgerConfiguration ledgerConfiguration,
        int partitionNumber,
        long walFileOffset
    ) {
        this.partitionNumber = partitionNumber;

        // Open first file
        final Path walDirectory = Path.of(ledgerConfiguration.wal().path() + "/" + partitionNumber);

        this.ledgerConfiguration = ledgerConfiguration;
        this.walDirectory = walDirectory;
        final int pagesCount = ledgerConfiguration.accountsPartition().partitionPagesCount();
        this.arena = Arena.ofConfined();
//        this.writeBuffers = new ByteBuffer[pagesCount];
        this.hashTableHolder = new SnapshotIndexPageHolder[pagesCount];
        this.pagesUpdated = new boolean[pagesCount];
        this.indexFilePaths = new Path[pagesCount];
        for (int i = 0; i < pagesCount; i++) {
//            writeBuffers[i] = ByteBuffer.allocateDirect(
//                alignSize(
//                    ledgerConfiguration.snapshot().writeFileBufferSize(),
//                    ledgerConfiguration.snapshot().alignmentSize()
//                )
//            );
            hashTableHolder[i] = new SnapshotIndexPageHolder(
                arena,
                ledgerConfiguration.accountsPartition().initialPartitionPageAccountsCapacity(),
                ledgerConfiguration.accountsPartition().maxPsl()
            );
            //TODO: неправильно, нужно получать значение, исходя из checkpoint файла, либо вычислять
            this.walFileOffset = 0;
            this.pagesUpdated[i] = false;
        }

        writeBuffer = ByteBuffer.allocateDirect(
            alignSize(
                ledgerConfiguration.snapshot().writeFileBufferSize(),
                ledgerConfiguration.snapshot().alignmentSize()
            )
        );
        this.maxFileSize = ledgerConfiguration.wal().maxFileSizeMb() * 1024 * 1024;
//        WAL_FILE_OFFSET_VAR_HANDLE.set(this, walFileOffset);
    }

    public void initialize() {
        createDirectory(this.walDirectory);
        resolveFilenames();
        openNewWalFile();
        openNewCheckpointFile();
    }

    private void createDirectory(Path walDirectory) {
        try {
            Files.createDirectories(walDirectory);
        } catch (IOException exception) {
            log.error("Error creating directory", exception);
            throw new RuntimeException(exception);
        }
    }

    private void resolveFilenames() {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));
        this.baseFilename = String.format(
            "%02d_%06d_%s",
            partitionNumber,
            walSequenceId,
            timestamp
        );
        this.walFilename = newWalFilename(baseFilename);
        this.checkpointFilename = newCheckpointFilename(baseFilename);
//        return String.format(
//            "%s%02d_%06d_%s",
//            ledgerConfiguration.snapshot().walFilePrefix(), partitionNumber,
//            walSequenceId,
////            (long) WAL_SEQUENCE_ID_VAR_HANDLE.get(this),
//            timestamp
//        );
    }

    private String newWalFilename(String newFilename) {
        return newFilename + "_snapshot-" + partitionNumber + ".wal";
    }

    private String indexFilename(String newFilename, int pageNumber) {
        return newFilename + "_snapshot-" + partitionNumber + "-" + pageNumber + ".idx";
    }

    private String newCheckpointFilename(String newFilename) {
        return newFilename + "_snapshot_checkpoint-" + partitionNumber + ".chk";
    }

    private void closeFileChannel(FileChannel fileChannel) {
        try {
            if (fileChannel != null && fileChannel.isOpen()) {
                fileChannel.force(true);
                fileChannel.close();
            }
        } catch (IOException exception) {
            log.error("Error closing file channel", exception);
            throw new RuntimeException(exception);
        }
    }

    public long write(
        MemorySegment sourceMemorySegment,
        long batchSize,
        long snapshotWalSequenceId,
        long snapshotOffset
    ) {
        try {
//            final int pageNumber = partitionNumber(accountId, hashTableHolder.length);

            final long fileOffset = walFileOffset;//(long) WAL_FILE_OFFSET_VAR_HANDLE.get(this);
            if (fileOffset >= maxFileSize) {
                rotateFiles();
            }

//            final ByteBuffer writeBuffer = writeBuffers[partitionNumber];

//            writeBuffer.clear();


//                final long accountOffset = hashTableHolder
//                writeBuffer.putLong(SNAPSHOT_WAL_MAGIC_PREFIX);
//                writeBuffer.putLong(walSequenceId);
//                writeBuffer.putLong(POSTGRES_SNAPSHOT_SIZE);
//                writeBuffer.putLong(batchSize / POSTGRES_SNAPSHOT_SIZE);
//                writeBuffer.put(HEADER_PADDING);
//                writeBuffer.flip();
//
//                final MemorySegment batchMemorySegment = ringBufferMemorySegment.asSlice(batchOffset, batchSize);
//
//                writeBuffer.put(
//                    batchMemorySegment.asByteBuffer()
//                );

            long walBytesWritten = 0;
            writeBuffer.clear();
            writeBuffer.putLong(SNAPSHOT_WAL_MAGIC_PREFIX);
            writeBuffer.putLong(batchSize);
            if (fileOffset + batchSize + HEADER_SIZE <= maxFileSize) {
                writeBuffer.put(
                    sourceMemorySegment.asSlice(snapshotOffset, batchSize).asByteBuffer()
                );
            } else {
                walBytesWritten = writeIterativelyLargeBatch(
                    snapshotOffset,
                    sourceMemorySegment,
                    batchSize,
                    fileOffset
                );
            }
            writeBuffer.flip();

            while (writeBuffer.hasRemaining()) {
                walBytesWritten += walFileChannel.write(writeBuffer);
            }

            if (batchSize > walBytesWritten) {
                writeBuffer.clear();
                writeBuffer.putLong(SNAPSHOT_WAL_MAGIC_PREFIX);
                writeBuffer.putLong(batchSize);

                walFileChannel.position(fileOffset);
                while (writeBuffer.hasRemaining()) {
                    walFileChannel.write(writeBuffer);
                }
                walFileChannel.position(fileOffset + walBytesWritten);
            }

            writeBuffer.clear();
            writeBuffer.putLong(snapshotWalSequenceId);
            writeBuffer.putLong(fileOffset);
            writeBuffer.put(CHECKPOINT_PADDING);
            writeBuffer.flip();

            walFileOffset += walBytesWritten;

            long checkpointBytesWritten = 0;
            while (writeBuffer.hasRemaining()) {
                checkpointBytesWritten += checkpointFileChannel.write(writeBuffer);
            }

            for (int i = 0; i < hashTableHolder.length; i++) {

                final UUID accountId = new UUID(
                    sourceMemorySegment.get(SNAPSHOT_BALANCE_TYPE, snapshotOffset + SNAPSHOT_ACCOUNT_ID_MSB_OFFSET),
                    sourceMemorySegment.get(SNAPSHOT_BALANCE_TYPE, snapshotOffset + SNAPSHOT_ACCOUNT_ID_LSB_OFFSET)
                );
                final int pageNumber = partitionNumber(accountId, POSTGRES_SNAPSHOT_SIZE);
                final SnapshotHashTable hashTable = hashTableHolder[pageNumber].hashTable();
                final long offset = hashTable.getOffset(accountId);
                hashTable.updateBalance(offset, sourceMemorySegment.get(SNAPSHOT_BALANCE_TYPE, snapshotOffset + SNAPSHOT_BALANCE_OFFSET));
//                hashTable.updateCount(offset, sourceMemorySegment.get(SNAPSHOT_ORDINAL_TYPE, snapshotOffset + SNAPSHOT_ORDINAL_OFFSET));
                hashTable.updateOrdinal(offset, sourceMemorySegment.get(SNAPSHOT_ORDINAL_TYPE, snapshotOffset + SNAPSHOT_ORDINAL_OFFSET));
                hashTable.updateWalOffset(offset, walFileOffset);

                pagesUpdated[pageNumber] = true;
            }

            for (int i = 0; i < pagesUpdated.length; i++) {
                if (!pagesUpdated[i]) {
                    continue;
                }
                final SnapshotHashTable hashTable = hashTableHolder[i].hashTable();
                final MemorySegment hashTableMemorySegment = hashTable.memorySegment();
                final FileChannel indexFileChannel = FileChannel.open(
                    Path.of(ledgerConfiguration.wal().path() + "/" + partitionNumber + "/" + indexFilename(baseFilename, i)),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE,
                    ExtendedOpenOption.DIRECT
                );
                indexFileChannel.force(true);
                indexFileChannel.position(0);
                indexFileChannel.write(
                    hashTableMemorySegment.asByteBuffer()
                );
                pagesUpdated[i] = false;
            }

            return walBytesWritten;

        } catch (IOException exception) {
            log.error("Error writing batch to file", exception);
            throw new RuntimeException(exception);
        }
    }

    private long writeIterativelyLargeBatch(long snapshotOffset, MemorySegment sourceMemorySegment, long batchSize, long fileOffset) throws IOException {
        long walBytesWritten = 0;
        long offset = snapshotOffset;
        while (offset < fileOffset + batchSize) {
            int pageSize = ledgerConfiguration.snapshot().writeFileBufferSize() < batchSize
                ? ledgerConfiguration.snapshot().writeFileBufferSize()
                : (int) batchSize;

            final MemorySegment pageMemorySegment = sourceMemorySegment.asSlice(offset, pageSize);
            writeBuffer.put(
                pageMemorySegment.asByteBuffer()
            );
            writeBuffer.flip();

            while (writeBuffer.hasRemaining()) {
                walBytesWritten += walFileChannel.write(writeBuffer);
            }

            writeBuffer.clear();
            offset += pageSize;
        }
        return walBytesWritten;
    }

    private void openNewWalFile() {
        try {
            final String walFileName = this.walFilename;

            final Path filePath = walDirectory.resolve(walFileName);

            // Open с Direct I/O flags
            this.walFileChannel = FileChannel.open(
                filePath,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE,
                ExtendedOpenOption.DIRECT
            ); // Direct I/O

            // Pre-allocate file для better performance
            this.walFileChannel.write(ByteBuffer.allocate(1), maxFileSize - 1);
            this.walFileChannel.force(true);
            this.walFileChannel.position(0);

            this.walFileOffset = 0;

            log.info("Opened new WAL file: shard={}, file={}", partitionNumber, walFileName);
        } catch (IOException exception) {
            log.error("Error opening new WAL file", exception);
            throw new RuntimeException(exception);
        }
    }

    private void openNewCheckpointFile() {
        try {
            final String checkpointFileName = this.checkpointFilename;


            final Path filePath = walDirectory.resolve(checkpointFileName);

            // Open с Direct I/O flags
            this.checkpointFileChannel = FileChannel.open(
                filePath,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.APPEND,
                ExtendedOpenOption.DIRECT
            ); // Direct I/O

            // Pre-allocate file для better performance
//            this.checkpointFileChannel.write(ByteBuffer.allocate(1), maxFileSize - 1);
            this.checkpointFileChannel.force(true);
            this.checkpointFileChannel.position(0);

            this.walFileOffset = 0;

//            walFileOffset.set(0);

            log.info("Opened new checkpoint file: shard={}, file={}", partitionNumber, checkpointFileName);
        } catch (IOException exception) {
            log.error("Error opening new checkpoint file", exception);
            throw new RuntimeException(exception);
        }
    }

    private void rotateFiles() throws IOException {
        log.debug(
            "Rotating WAL file: shard={}, currentSize={}",
            partitionNumber,
            walFileOffset
//            walFileOffset.get()
        );

//        walSequenceId.incrementAndGet();
        walSequenceId++;
        resolveFilenames();
        closeFileChannel(walFileChannel);
        openNewWalFile();
        closeFileChannel(checkpointFileChannel);
        openNewCheckpointFile();
    }

    private int alignSize(int size, int alignment) {
        return ((size + alignment - 1) / alignment) * alignment;
    }

    private long calculateChecksum(ByteBuffer buffer, int offset, int length) {
        long checksum = 0;
        for (int i = offset; i < offset + length - 8; i += 8) {
            if (i + 8 <= buffer.capacity()) {
                checksum ^= buffer.getLong(i);
            }
        }
        return checksum;
    }
}
