package org.seleznyov.iyu.kfin.ledgerservice.core.constants;

public interface EntryRecordPostgreSQLConstants {
    String ENTRY_RECORD_COPY_SQL = """
        (id, account_id, transaction_id, entry_type, amount,
         created_at_millis, operation_date_epoch_day, idempotency_key,
         currency_code, entry_ordinal)
        FROM STDIN WITH (FORMAT BINARY)
        """;
}
