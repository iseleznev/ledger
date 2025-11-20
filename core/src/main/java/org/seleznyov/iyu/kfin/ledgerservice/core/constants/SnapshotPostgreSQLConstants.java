package org.seleznyov.iyu.kfin.ledgerservice.core.constants;

public interface SnapshotPostgreSQLConstants {
    String SNAPSHOT_COPY_SQL = """
        (balance, id, created_at, operation_day,
         account_id, currency_code, ordinal,
         entry_record_id, entry_record_ordinal)
        FROM STDIN WITH (FORMAT BINARY)
        """;
}
