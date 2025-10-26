package org.seleznyov.iyu.kfin.ledgerservice.core.constants;

import java.lang.foreign.ValueLayout;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;

/**
 * Constants for TransferStamp - internal ring buffer format.
 *
 * This represents the data stored in MWSR/SWSR ring buffers for processing.
 * It does NOT include CRC32 because data integrity was already validated
 * before writing to the ring buffer.
 *
 * Layout (cache-line aligned):
 * - Protocol version (4 bytes) - kept for versioning
 * - Transfer data (92 bytes) - business data for processing
 * - NO CRC32 - removed after validation
 * - Padding to cache line boundary
 *
 * This format is optimized for:
 * - Fast access by processors (no CRC overhead)
 * - Cache-line alignment for performance
 * - Future extensibility (can add processing-specific fields)
 */
public interface TransferOperationConstants {
    // Protocol version (kept for compatibility)
    int PROTOCOL_VERSION = 1;

    // === Ring Buffer Fields (what goes to MWSR/SWSR buffers) ===

    int TRANSFER_OPERATION_VERSION_OFFSET = 0;
    ValueLayout.OfInt TRANSFER_OPERATION_VERSION_TYPE = ValueLayout.JAVA_INT;

    int TRANSFER_OPERATION_AMOUNT_OFFSET = (int) (TRANSFER_OPERATION_VERSION_OFFSET + TRANSFER_OPERATION_VERSION_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_OPERATION_AMOUNT_TYPE = ValueLayout.JAVA_LONG;

    int TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET = (int) (TRANSFER_OPERATION_AMOUNT_OFFSET + TRANSFER_OPERATION_AMOUNT_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_OPERATION_ACCOUNT_ID_TYPE = ValueLayout.JAVA_LONG;
    int TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET = (int) (TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_MSB_OFFSET + TRANSFER_OPERATION_ACCOUNT_ID_TYPE.byteSize());

    int TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_MSB_OFFSET = (int) (TRANSFER_OPERATION_DEBIT_ACCOUNT_ID_LSB_OFFSET + TRANSFER_OPERATION_ACCOUNT_ID_TYPE.byteSize());
    int TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_LSB_OFFSET = (int) (TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_MSB_OFFSET + TRANSFER_OPERATION_ACCOUNT_ID_TYPE.byteSize());

    int TRANSFER_OPERATION_CREATED_AT_OFFSET = (int) (TRANSFER_OPERATION_CREDIT_ACCOUNT_ID_LSB_OFFSET + TRANSFER_OPERATION_ACCOUNT_ID_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_OPERATION_CREATED_AT_TYPE = ValueLayout.JAVA_LONG;

    int TRANSFER_OPERATION_ID_MSB_OFFSET = (int) (TRANSFER_OPERATION_CREATED_AT_OFFSET + TRANSFER_OPERATION_CREATED_AT_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_OPERATION_ID_TYPE = ValueLayout.JAVA_LONG;
    int TRANSFER_OPERATION_ID_LSB_OFFSET = (int) (TRANSFER_OPERATION_ID_MSB_OFFSET + TRANSFER_OPERATION_ID_TYPE.byteSize());

    int TRANSFER_OPERATION_IDEMPOTENCY_KEY_MSB_OFFSET = (int) (TRANSFER_OPERATION_ID_LSB_OFFSET + TRANSFER_OPERATION_ID_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE = ValueLayout.JAVA_LONG;
    int TRANSFER_OPERATION_IDEMPOTENCY_KEY_LSB_OFFSET = (int) (TRANSFER_OPERATION_IDEMPOTENCY_KEY_MSB_OFFSET + TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE.byteSize());

    int TRANSFER_OPERATION_CURRENCY_CODE_OFFSET = (int) (TRANSFER_OPERATION_IDEMPOTENCY_KEY_LSB_OFFSET + TRANSFER_OPERATION_IDEMPOTENCY_KEY_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_OPERATION_CURRENCY_CODE_TYPE = ValueLayout.JAVA_LONG;

    // Total size of meaningful data (without padding)
    // Note: NO CRC32 field here - it's only in TransferRequest
    int TRANSFER_OPERATION_RAW_SIZE = (int) (TRANSFER_OPERATION_CURRENCY_CODE_OFFSET + TRANSFER_OPERATION_CURRENCY_CODE_TYPE.byteSize());

    // Cache-line aligned size for ring buffer storage
    int TRANSFER_OPERATION_SIZE = (TRANSFER_OPERATION_RAW_SIZE + CPU_CACHE_LINE_SIZE - 1) & -CPU_CACHE_LINE_SIZE;

    /*
     * Future extension possibilities:
     * - Processing timestamp (when entered ring buffer)
     * - Routing information (which partition)
     * - Priority level
     * - Retry count
     * - Processing state flags
     *
     * These fields would be specific to internal processing and NOT part of network protocol.
     */
}