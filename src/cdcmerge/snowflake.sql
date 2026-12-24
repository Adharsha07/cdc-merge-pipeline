-- The same pipeline in Snowflake: streams + tasks + MERGE.
-- Mirrors src/cdcmerge/pipeline.py step for step.

-- 1. Landing table. Snowpipe or the Kafka connector appends raw change events here.
--    (Kafka connector tables land RECORD_CONTENT / RECORD_METADATA VARIANTs; flatten into these columns.)
CREATE TABLE IF NOT EXISTS raw.customer_changes (
    event_id   STRING      NOT NULL,
    op         STRING      NOT NULL,   -- 'c', 'u', 'd' (Debezium op codes)
    key        NUMBER      NOT NULL,
    lsn        NUMBER      NOT NULL,   -- source log position: commit order
    payload    VARIANT,                -- row image after the change, NULL for deletes
    loaded_at  TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 2. Target table with the LSN and a tombstone flag.
CREATE TABLE IF NOT EXISTS core.customers (
    id        NUMBER PRIMARY KEY,
    name      STRING,
    email     STRING,
    tier      STRING,
    _lsn      NUMBER  NOT NULL,
    _deleted  BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE OR REPLACE VIEW core.customers_current AS
    SELECT id, name, email, tier FROM core.customers WHERE NOT _deleted;

-- 3. A stream is the checkpoint: it tracks which raw rows have not been consumed yet.
--    APPEND_ONLY because the landing table only ever gets inserts.
CREATE OR REPLACE STREAM raw.customer_changes_stream
    ON TABLE raw.customer_changes APPEND_ONLY = TRUE;

-- 4. A task runs the merge when there is new data. Consuming the stream inside the
--    MERGE's transaction advances its offset only if the MERGE commits, which is
--    the same "merge and checkpoint together" rule as the SQLite version.
CREATE OR REPLACE TASK core.merge_customers
    WAREHOUSE = transform_wh
    SCHEDULE = '1 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('raw.customer_changes_stream')
AS
MERGE INTO core.customers AS t
USING (
    -- Dedup redelivered copies and keep only the newest change per key in this batch.
    -- Snowflake has no UNIQUE enforcement, so dedup on event_id happens here instead
    -- of at landing; the LSN guard below makes a copy that slips through harmless.
    SELECT key, op, lsn,
           payload:name::STRING  AS name,
           payload:email::STRING AS email,
           payload:tier::STRING  AS tier
    FROM raw.customer_changes_stream
    QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY lsn DESC, event_id DESC) = 1
) AS s
ON t.id = s.key
-- Newer change wins; an older event arriving late is ignored.
WHEN MATCHED AND s.lsn > t._lsn THEN UPDATE SET
    name = s.name, email = s.email, tier = s.tier,
    _lsn = s.lsn, _deleted = (s.op = 'd')
-- Unknown key: insert it, as a tombstone if the first thing we see is a delete.
WHEN NOT MATCHED THEN INSERT (id, name, email, tier, _lsn, _deleted)
    VALUES (s.key, s.name, s.email, s.tier, s.lsn, s.op = 'd');

ALTER TASK core.merge_customers RESUME;

-- 5. Tombstone housekeeping: only purge below (max LSN - max lateness you accept).
--    Purge earlier and a late update recreates a deleted customer.
-- DELETE FROM core.customers
--   WHERE _deleted AND _lsn < (SELECT MAX(lsn) FROM raw.customer_changes) - :max_lateness;
