package org.seleznyov.iyu.kfin.ledgerservice.core.postgres;

import com.zaxxer.hikari.HikariDataSource;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;
import org.postgresql.copy.CopyOperation;
import org.postgresql.core.QueryExecutor;
import org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties.LedgerConfiguration;
import org.seleznyov.iyu.kfin.ledgerservice.core.constants.EntryRecordOffsetConstants;
import org.seleznyov.iyu.kfin.ledgerservice.core.constants.PostgresConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * PostgreSQL writer для high-throughput COPY operations.
 *
 * Поддерживает два режима:
 * 1. Dedicated connection - connection живёт весь lifecycle writer'а (рекомендуется)
 * 2. Pooled connection - checkout/checkin из HikariCP на каждый write()
 */
public class PostgresWriter {

    private static final Logger log = LoggerFactory.getLogger(PostgresWriter.class);

    private static final int TOTAL_SIZE_RESULTS_ARRAY_INDEX = 0;
    private static final int ENTRIES_COUNT_RESULTS_ARRAY_INDEX = 1;

    private final LedgerConfiguration ledgerConfiguration;
    private final DataSource dataSource;  // Interface для гибкости
    private final int optimalChunkSize;
    private final int optimalChunkRecordsCount;
    private final String copySql;
    private final byte[] reusableChunk;
    private final long[] sendResults = new long[2];

    // Dedicated connection (если useDedicatedConnection = true)
    private Connection dedicatedConnection;
    private final boolean useDedicatedConnection;
//    private final long batchSlotOffset = 0;
//    private final long batchRawSize = optimalChunkSize;
//    private final byte[] reusableChunk = new byte[(int) batchRawSize];
//    private final long[] sentResults = new long[2];

    public PostgresWriter(
        LedgerConfiguration ledgerConfiguration,
        DataSource dataSource,
        //HikariDataSource dataSource,
        String copySql,
        boolean useDedicatedConnection
    ) {
        this.ledgerConfiguration = ledgerConfiguration;
        this.dataSource = dataSource;
        this.copySql = copySql;
        this.useDedicatedConnection = useDedicatedConnection;
        this.optimalChunkRecordsCount = ledgerConfiguration.postgres().batchRecordsCount();
        this.optimalChunkSize = this.optimalChunkRecordsCount * EntryRecordOffsetConstants.POSTGRES_ENTRY_RECORD_SIZE;
        this.reusableChunk = new byte[this.optimalChunkSize];

        log.debug("PostgresWriter created: useDedicatedConnection={}, chunkSize={}KB",
            useDedicatedConnection, optimalChunkSize / 1024);
    }

    /**
     * Инициализация dedicated connection.
     * Вызывается один раз при создании worker (если useDedicatedConnection = true).
     */
    public void initialize() throws SQLException {
        if (useDedicatedConnection) {
            this.dedicatedConnection = dataSource.getConnection();
            this.dedicatedConnection.setAutoCommit(false);
            log.info("Dedicated PostgreSQL connection initialized for COPY operations");
        }
    }

    /**
     * Освобождение dedicated connection.
     * Вызывается при shutdown worker.
     */
    public void close() throws SQLException {
        if (dedicatedConnection != null && !dedicatedConnection.isClosed()) {
            dedicatedConnection.close();
            log.info("Dedicated PostgreSQL connection closed");
        }
    }

    public long write(
        MemorySegment memorySegment,
        long sourceOffset,
        int writeSize
    ) {
        long startTime = System.nanoTime();

        Connection connection = null;
        boolean shouldClose = false;

        try {
            // Выбираем dedicated или pooled connection
            if (useDedicatedConnection) {
                connection = dedicatedConnection;
                shouldClose = false;  // Не закрываем dedicated connection
            } else {
                connection = dataSource.getConnection();  // Checkout from pool
                connection.setAutoCommit(false);
                shouldClose = true;
            }

            // Получаем прямой доступ к QueryExecutor
            QueryExecutor queryExecutor = queryExecutor(connection);

            // Начинаем COPY операцию
            final CopyOperation copyOperation = queryExecutor.startCopy(copySql, true);
            final CopyIn copyIn = (CopyIn) copyOperation;

            // Отправляем данные оптимальными chunk'ами
            copyIteratively(memorySegment, copyIn, sourceOffset, writeSize, reusableChunk, sendResults);
            copyIn.flushCopy();

            // Завершаем COPY
            copyIn.endCopy();

            connection.commit();

            if (log.isDebugEnabled()) {
                long totalTime = System.nanoTime() - startTime;
                log.debug("PostgreSQL COPY completed in {}μs", totalTime / 1000);
            }

            return sendResults[TOTAL_SIZE_RESULTS_ARRAY_INDEX];

        } catch (SQLException exception) {
            long sendTime = System.nanoTime() - startTime;
            log.error("Error in PostgreSQL COPY operation after {}μs: {}",
                sendTime / 1000, exception.getMessage(), exception);

            // Rollback при ошибке (для dedicated connection)
            if (useDedicatedConnection && dedicatedConnection != null) {
                try {
                    dedicatedConnection.rollback();
                } catch (SQLException rollbackEx) {
                    log.error("Failed to rollback transaction", rollbackEx);
                }
            }

            throw new RuntimeException("PostgreSQL COPY operation failed", exception);

        } catch (Exception exception) {
            log.error("Unexpected error in PostgreSQL write", exception);
            throw new RuntimeException("PostgreSQL write failed", exception);

        } finally {
            // Закрываем pooled connection (return to pool)
            if (shouldClose) {
                try {
                    connection.close();
                } catch (SQLException e) {
                    log.error("Failed to close pooled connection", e);
                }
            }
        }
    }

    private void copyIteratively(MemorySegment memorySegment, CopyIn copyIn, long batchSlotOffset, int batchRawSize, byte[] reusableChunk, long[] results) throws SQLException {

        long totalSize = memorySegment.byteSize();
        long maxAcceptableSize = batchRawSize;
        if (maxAcceptableSize > totalSize - batchSlotOffset) {
            maxAcceptableSize = totalSize - batchSlotOffset;
        }
        int sent = 0;

        // ✅ Переиспользуемый buffer - создается один раз
//        byte[] reusableChunk = new byte[(int) batchRawSize];
        long entriesCount = 0;

        log.debug("Starting to send {} bytes in chunks of {}KB", totalSize, optimalChunkSize / 1024);

        while (sent < batchRawSize) {
//            long remainingSize = totalSize - sent;
            int acceptableSize = batchRawSize - sent;

            if (acceptableSize > optimalChunkSize) {
                acceptableSize = optimalChunkSize;
            }
//            entriesCount += batchSlotOffset + sent;
            int currentChunkSize = acceptableSize + 2;

            // ✅ Bulk copy из MemorySegment в reusable array (единственное copying)
            //TODO: переделать на отправку по батчам, ведь у каждого батча есть заголовок
            final int postgresChunkSize = copyMemorySegmentToArray(
                memorySegment,
                batchSlotOffset + sent,
                reusableChunk,
                currentChunkSize
            );

            // ✅ Прямая отправка через network БЕЗ промежуточных stream'ов
            copyIn.writeToCopy(reusableChunk, 0, postgresChunkSize);

            sent += currentChunkSize;

            if (log.isTraceEnabled() && sent % (10 * optimalChunkSize) == 0) {
                log.trace("Sent {} / {} bytes ({}%)", sent, totalSize, (sent * 100L) / totalSize);
            }
        }

        log.debug("Completed sending {} bytes in {} chunks", totalSize, (sent + optimalChunkSize - 1) / optimalChunkSize);

        results[TOTAL_SIZE_RESULTS_ARRAY_INDEX] = totalSize;//calculateEntryCountFromSize(totalSize);
        results[ENTRIES_COUNT_RESULTS_ARRAY_INDEX] = entriesCount;
    }

    /**
     * ✅ Оптимизированное copying из MemorySegment в byte array
     */
    private int copyMemorySegmentToArray(
        MemorySegment source,
        long sourceOffset,
        byte[] target,
        int copySize
    ) {
        try {
            // Создаем slice без дополнительных проверок
//            MemorySegment sourceSlice = source.asSlice(sourceOffset, copySize);
            long dataOffset = sourceOffset + PostgresConstants.POSTGRES_HEADER_SIZE;
            long terminatorOffset = dataOffset + copySize;

            MemorySegment targetMemorySlice = MemorySegment.ofArray(target);//.asSlice(0, copySize);

            // Bulk memory copy (JVM оптимизирует это до memcpy)
            MemorySegment.copy(PostgresConstants.POSTGRES_SIGNATURE_MEMORY_SEGMENT, 0, targetMemorySlice, 0, PostgresConstants.POSTGRES_HEADER_SIZE);
            MemorySegment.copy(source, sourceOffset, targetMemorySlice, dataOffset, copySize);
            targetMemorySlice.set(ValueLayout.JAVA_SHORT, terminatorOffset, (short) -1);

            return PostgresConstants.POSTGRES_HEADER_SIZE + copySize + (int) ValueLayout.JAVA_SHORT.byteSize();
        } catch (Exception e) {
            log.error("Error copying memory segment to array: source_offset={}, copy_size={}",
                sourceOffset, copySize, e);
            throw new RuntimeException("Memory copy failed", e);
        }
    }

    private QueryExecutor queryExecutor(Connection connection) throws SQLException {
        try {
            // Unwrap до PGConnection
            PGConnection pgConnection = connection.unwrap(PGConnection.class);

            // Получаем QueryExecutor через reflection
            Method getQueryExecutorMethod = pgConnection.getClass().getMethod("getQueryExecutor");
            QueryExecutor executor = (QueryExecutor) getQueryExecutorMethod.invoke(pgConnection);

            log.debug("Successfully obtained QueryExecutor: {}", executor.getClass().getSimpleName());
            return executor;

        } catch (Exception e) {
            log.error("Cannot access QueryExecutor via reflection", e);
            throw new SQLException("Cannot access PostgreSQL QueryExecutor", e);
        }
    }
}
