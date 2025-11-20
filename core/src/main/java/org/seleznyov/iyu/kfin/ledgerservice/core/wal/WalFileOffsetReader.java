package org.seleznyov.iyu.kfin.ledgerservice.core.wal;

import com.sun.nio.file.ExtendedOpenOption;
import org.seleznyov.iyu.kfin.ledgerservice.core.constants.WalConstants;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Comparator;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.WalConstants.WAL_HEADER_SIZE;

public class WalFileOffsetReader {

    private static final Logger log = org.slf4j.LoggerFactory.getLogger(WalFileOffsetReader.class);

    // Паттерн для извлечения timestamp из имени WAL файла
    // Формат: {prefix}{partition}_{sequence}_{timestamp}.wal
    // Пример: wal_00_000001_20241028_123456.wal
    private static final String FILENAME_DATETIME_PATTERN = ".*_(\\d{8}_\\d{6})\\.";
    private static final Pattern WAL_FILENAME_PATTERN = Pattern.compile(FILENAME_DATETIME_PATTERN + "wal$");
    private static final Pattern CHECKPOINT_FILENAME_PATTERN = Pattern.compile(FILENAME_DATETIME_PATTERN + "chk$");
    private static final DateTimeFormatter TIMESTAMP_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss");

    private final ByteBuffer checkPointBuffer = ByteBuffer.allocate(Long.BYTES * 2);
    private final ByteBuffer walHeaderPointBuffer = ByteBuffer.allocate((int) WAL_HEADER_SIZE);
    private long walCheckpointWalFileOffset = 0;
    private long walFileOffset = 0;
    private long walSequenceId = 0;

    public long[] readOffset(int partitionNumber, int workerIndex, String fileDirectoryPath) {
        final Path directory = directory(fileDirectoryPath);
        final String walFilename = resolveWalFilename(directory);
        final String checkpointFilename = resolveCheckpointFilename(directory);

        exploreCheckpoint(directory, checkpointFilename);
        exploreWal(directory, walFilename);

        return new long[]{walSequenceId, walFileOffset};
    }

    private Path directory(String walPath) {
        try {
            return Path.of(walPath);
        } catch (InvalidPathException exception) {
            log.error("Error directory path", exception);
            throw new RuntimeException(exception);
        }
    }

    private String resolveWalFilename(Path directory) {
        return resolveFilename(directory, WAL_FILENAME_PATTERN);
    }

    private String resolveCheckpointFilename(Path directory) {
        return resolveFilename(directory, CHECKPOINT_FILENAME_PATTERN);
    }

    /**
     * Ищет WAL файл с самой последней датой в указанной директории.
     *
     * @param directory директория для поиска WAL файлов
     * @return имя найденного файла с максимальной датой
     * @throws RuntimeException если директория не существует, недоступна, или WAL файлы не найдены
     */
    private String resolveFilename(Path directory, Pattern pattern) {
        log.debug("Searching for latest WAL file in directory: {}", directory);

        if (!Files.exists(directory)) {
            log.error("WAL directory does not exist: {}", directory);
            throw new RuntimeException("WAL directory does not exist: " + directory);
        }

        if (!Files.isDirectory(directory)) {
            log.error("Path is not a directory: {}", directory);
            throw new RuntimeException("Path is not a directory: " + directory);
        }

        try (var stream = Files.list(directory)) {
            // Найти все файлы с расширением .wal в директории
            Optional<Path> latestWalFile = stream
                .filter(path -> path.toString().endsWith(".wal"))
                .max(Comparator.comparing(path -> extractTimestampFromFilename(path.getFileName().toString(), pattern)));

            if (latestWalFile.isEmpty()) {
                log.error("No WAL files found in directory: {}", directory);
                throw new RuntimeException("No WAL files found in directory: " + directory);
            }

            String filename = latestWalFile.get().getFileName().toString();
            log.info("Found latest WAL file: {}", filename);
            return filename;

        } catch (IOException exception) {
            log.error("Error reading directory: {}", directory, exception);
            throw new RuntimeException("Error reading directory: " + directory, exception);
        }
    }

    /**
     * Извлекает timestamp из имени WAL файла.
     * Формат имени: {prefix}{partition}_{sequence}_{timestamp}.wal
     * Пример: wal_00_000001_20241028_123456.wal
     *
     * @param filename имя WAL файла
     * @return LocalDateTime объект для сравнения, или MIN если не удалось распарсить
     */
    private LocalDateTime extractTimestampFromFilename(String filename, Pattern pattern) {
        final Matcher matcher = pattern.matcher(filename);
        if (!matcher.matches()) {
            log.warn("Filename does not match WAL pattern: {}", filename);
            return LocalDateTime.MIN; // Вернуть минимальную дату для файлов с неправильным форматом
        }

        final String timestampString = matcher.group(1);
        try {
            LocalDateTime timestamp = LocalDateTime.parse(timestampString, TIMESTAMP_FORMATTER);
            log.trace("Extracted timestamp {} from filename {}", timestamp, filename);
            return timestamp;
        } catch (DateTimeParseException exception) {
            log.warn("Failed to parse timestamp from filename: {}", filename, exception);
            return LocalDateTime.MIN;
        }
    }

    private void exploreCheckpoint(Path directory, String checkpointFilename) {
        final Path checkpointFilePath = directory.resolve(checkpointFilename);
        final long fileSize = checkpointFilePath.toFile().length();
        if (fileSize > Long.BYTES * 2) {
            try {
                final FileChannel checkpointFileChannel = FileChannel.open(
                    checkpointFilePath,
                    StandardOpenOption.READ,
                    ExtendedOpenOption.DIRECT
                );
                checkpointFileChannel.position(fileSize - Long.BYTES * 2);
                checkpointFileChannel.read(checkPointBuffer);
                checkpointFileChannel.close();
                checkPointBuffer.flip();
//                this.walCheckpointSequenceId = checkPointBuffer.getLong();
                this.walCheckpointWalFileOffset = checkPointBuffer.getLong();
            } catch (IOException exception) {
                log.error("Error reading checkpoint file", exception);
                throw new RuntimeException(exception);
            }
        }
    }

    private void exploreWal(Path directory, String walFilename) {
        final Path walFilePath = directory.resolve(walFilename);
        final long fileSize = walFilePath.toFile().length();
        if (fileSize > 0) {
            try {
                final FileChannel walFileChannel = FileChannel.open(
                    walFilePath,
                    StandardOpenOption.READ,
                    ExtendedOpenOption.DIRECT
                );
                walFileChannel.position(this.walCheckpointWalFileOffset);
                walFileChannel.read(walHeaderPointBuffer);
                walHeaderPointBuffer.position((int) WalConstants.WAL_BATCH_ENTRIES_COUNT_OFFSET);

                long count = walHeaderPointBuffer.getLong();
                walHeaderPointBuffer.position((int) WalConstants.WAL_ENTRY_RECORD_SIZE_OFFSET);
                long recordSize = walHeaderPointBuffer.getLong();
                long expectedBatchSize = count * recordSize;
                walHeaderPointBuffer.position((int) WalConstants.WAL_SEQUENCE_ID_OFFSET);
                long expectedSequenceId = walHeaderPointBuffer.getLong();
                if (fileSize <= this.walCheckpointWalFileOffset + expectedBatchSize + WAL_HEADER_SIZE) {
                    walFileChannel.close();
                    this.walSequenceId = expectedSequenceId;
                    this.walFileOffset = this.walCheckpointWalFileOffset + expectedBatchSize + WAL_HEADER_SIZE;
                    return;
                }
                long currentOffset = this.walCheckpointWalFileOffset + expectedBatchSize + WAL_HEADER_SIZE;
                while (currentOffset < fileSize) {
                    if (fileSize - currentOffset < WAL_HEADER_SIZE) {
                        walFileChannel.close();
                        this.walSequenceId = expectedSequenceId;
                        this.walFileOffset = currentOffset;
                        return;
                    }
                    checkPointBuffer.flip();
                    walFileChannel.position(currentOffset);
                    walFileChannel.read(checkPointBuffer);
                    walHeaderPointBuffer.position((int) WalConstants.WAL_MAGIC_PREFIX_OFFSET);
                    if (walHeaderPointBuffer.getLong() != WalConstants.WAL_MAGIC_PREFIX) {
                        walFileChannel.close();
                        this.walSequenceId = expectedSequenceId;
                        this.walFileOffset = this.walCheckpointWalFileOffset + expectedBatchSize + WAL_HEADER_SIZE;
                        return;
                    }
                    count = walHeaderPointBuffer.getLong();
                    walHeaderPointBuffer.position((int) WalConstants.WAL_ENTRY_RECORD_SIZE_OFFSET);
                    recordSize = walHeaderPointBuffer.getLong();
                    expectedBatchSize = count * recordSize;
                    walHeaderPointBuffer.position((int) WalConstants.WAL_SEQUENCE_ID_OFFSET);
                    expectedSequenceId = walHeaderPointBuffer.getLong();
                    if (fileSize <= this.walCheckpointWalFileOffset + expectedBatchSize + WAL_HEADER_SIZE) {
                        walFileChannel.close();
                        this.walSequenceId = expectedSequenceId;
                        this.walFileOffset = this.walCheckpointWalFileOffset + expectedBatchSize + WAL_HEADER_SIZE;
                        return;
                    }
                    currentOffset += expectedBatchSize + WAL_HEADER_SIZE;
                }
                walFileChannel.close();
            } catch (IOException exception) {
                log.error("Error reading checkpoint file", exception);
                throw new RuntimeException(exception);
            }
        }
    }
}
