-- catalog-override: engine-only: Snapshot affected input tables before applying the shared DML batch.
CREATE TEMP TABLE cb_before_{table} AS SELECT * FROM {table}
