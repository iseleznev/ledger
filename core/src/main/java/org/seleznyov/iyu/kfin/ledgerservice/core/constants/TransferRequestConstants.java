package org.seleznyov.iyu.kfin.ledgerservice.core.constants;

import java.lang.foreign.ValueLayout;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.CommonConstants.CPU_CACHE_LINE_SIZE;

/**
 * Constants for TransferRequest - network protocol format.
 *
 * This represents the data that arrives over the network from clients.
 * It includes CRC32 for data integrity validation before processing.
 *
 * Layout (cache-line aligned):
 * - Protocol version (4 bytes)
 * - Transfer data (92 bytes)
 * - CRC32 checksum (4 bytes) - validates the data before ring buffer
 * - Padding to cache line boundary
 *
 * After CRC validation, data is copied to ring buffer as TransferStamp (without CRC).
 */
public interface TransferRequestConstants {
    // Protocol version
    int TRANSFER_REQUEST_PROTOCOL_VERSION = 1;

    // === Network Protocol Fields (what arrives from client) ===

    int TRANSFER_REQUEST_PROTOCOL_VERSION_OFFSET = 0;
    ValueLayout.OfInt TRANSFER_REQUEST_PROTOCOL_VERSION_TYPE = ValueLayout.JAVA_INT;

    int TRANSFER_REQUEST_AMOUNT_OFFSET = (int) (TRANSFER_REQUEST_PROTOCOL_VERSION_OFFSET + TRANSFER_REQUEST_PROTOCOL_VERSION_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_REQUEST_AMOUNT_TYPE = ValueLayout.JAVA_LONG;

    int TRANSFER_REQUEST_DEBIT_ACCOUNT_ID_MSB_OFFSET = (int) (TRANSFER_REQUEST_AMOUNT_OFFSET + TRANSFER_REQUEST_AMOUNT_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_REQUEST_ACCOUNT_ID_TYPE = ValueLayout.JAVA_LONG;
    int TRANSFER_REQUEST_DEBIT_ACCOUNT_ID_LSB_OFFSET = (int) (TRANSFER_REQUEST_DEBIT_ACCOUNT_ID_MSB_OFFSET + TRANSFER_REQUEST_ACCOUNT_ID_TYPE.byteSize());

    int TRANSFER_REQUEST_CREDIT_ACCOUNT_ID_MSB_OFFSET = (int) (TRANSFER_REQUEST_DEBIT_ACCOUNT_ID_LSB_OFFSET + TRANSFER_REQUEST_ACCOUNT_ID_TYPE.byteSize());
    int TRANSFER_REQUEST_CREDIT_ACCOUNT_ID_LSB_OFFSET = (int) (TRANSFER_REQUEST_CREDIT_ACCOUNT_ID_MSB_OFFSET + TRANSFER_REQUEST_ACCOUNT_ID_TYPE.byteSize());

    int TRANSFER_REQUEST_CREATED_AT_OFFSET = (int) (TRANSFER_REQUEST_CREDIT_ACCOUNT_ID_LSB_OFFSET + TRANSFER_REQUEST_ACCOUNT_ID_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_REQUEST_CREATED_AT_TYPE = ValueLayout.JAVA_LONG;

    int TRANSFER_REQUEST_TRANSFER_ID_MSB_OFFSET = (int) (TRANSFER_REQUEST_CREATED_AT_OFFSET + TRANSFER_REQUEST_CREATED_AT_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_REQUEST_TRANSFER_ID_TYPE = ValueLayout.JAVA_LONG;
    int TRANSFER_REQUEST_TRANSFER_ID_LSB_OFFSET = (int) (TRANSFER_REQUEST_TRANSFER_ID_MSB_OFFSET + TRANSFER_REQUEST_TRANSFER_ID_TYPE.byteSize());

    int TRANSFER_REQUEST_IDEMPOTENCY_KEY_MSB_OFFSET = (int) (TRANSFER_REQUEST_TRANSFER_ID_LSB_OFFSET + TRANSFER_REQUEST_TRANSFER_ID_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_REQUEST_IDEMPOTENCY_KEY_TYPE = ValueLayout.JAVA_LONG;
    int TRANSFER_REQUEST_IDEMPOTENCY_KEY_LSB_OFFSET = (int) (TRANSFER_REQUEST_IDEMPOTENCY_KEY_MSB_OFFSET + TRANSFER_REQUEST_IDEMPOTENCY_KEY_TYPE.byteSize());

    int TRANSFER_REQUEST_CURRENCY_CODE_OFFSET = (int) (TRANSFER_REQUEST_IDEMPOTENCY_KEY_LSB_OFFSET + TRANSFER_REQUEST_IDEMPOTENCY_KEY_TYPE.byteSize());
    ValueLayout.OfLong TRANSFER_REQUEST_CURRENCY_CODE_TYPE = ValueLayout.JAVA_LONG;

    // CRC32 checksum field (validates all data above)
    int TRANSFER_REQUEST_CRC32_OFFSET = (int) (TRANSFER_REQUEST_CURRENCY_CODE_OFFSET + TRANSFER_REQUEST_CURRENCY_CODE_TYPE.byteSize());
    ValueLayout.OfInt TRANSFER_REQUEST_CRC32_TYPE = ValueLayout.JAVA_INT;

    // Total size of meaningful data (without padding)
    int TRANSFER_REQUEST_RAW_SIZE = (int) (TRANSFER_REQUEST_CRC32_OFFSET + TRANSFER_REQUEST_CRC32_TYPE.byteSize());

    // Cache-line aligned size for network transfer
    int TRANSFER_REQUEST_SIZE = (TRANSFER_REQUEST_RAW_SIZE + CPU_CACHE_LINE_SIZE - 1) & -CPU_CACHE_LINE_SIZE;

    // Size of data that needs CRC validation (everything except CRC itself)
    int TRANSFER_REQUEST_CRC_DATA_SIZE = TRANSFER_REQUEST_CRC32_OFFSET;
}