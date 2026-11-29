-- Adds operatorReason to an existing dropped_events table: why an operator skipped a transaction,
-- on its SKIPPED_BY_OPERATOR marker row. Stage 1 refuses to start without the column.
-- Run once, with stage 1 stopped, before deploying the version with blocked-transaction recovery:
--
--   spark-sql ... -f db/alter_dropped_events_add_operator_reason.sql   (replace {{CATALOG_SCHEMA}} first)
--
-- New installs get the column from create_dropped_events_table.deltalake.sql. Not named
-- *.deltalake.sql, so SeedJob does not run it.

ALTER TABLE {{CATALOG_SCHEMA}}.dropped_events ADD COLUMNS (
    operatorReason STRING COMMENT 'Why the operator skipped the transaction (SKIPPED_BY_OPERATOR marker row)'
);
