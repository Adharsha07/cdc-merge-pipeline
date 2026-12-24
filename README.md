# cdc-merge-pipeline

Apply a stream of change-data-capture (CDC) events into a table **correctly and idempotently**, even when the events
arrive out of order, more than once, or in a batch that gets replayed after a crash. Runs on SQLite with no setup, and
ships the same design as Snowflake streams + tasks + `MERGE`.

## The problem

CDC tools (Debezium, Fivetran, AWS DMS, the Snowflake Kafka connector) read a database's change log and send one event
per inserted, updated or deleted row. Delivery is **at least once** and **not in order**: Kafka partitions, retries and
parallel consumers reorder events, and a consumer that crashes before committing its offset gets the same batch again.

The obvious pipeline, "insert on insert, update on update, delete on delete, as they arrive", quietly drifts away from
the source. Customers come back after being deleted, updates are lost, and old values overwrite new ones. Nobody
notices until a report is wrong.

## The fix: three rules

1. **Dedup on landing.** Every event has a unique `event_id`; the raw table has a UNIQUE constraint, so a redelivered
   copy is ignored.
2. **The newest change per key wins, by source log position (LSN), not by arrival.** Inside a batch, `ROW_NUMBER()`
   keeps one row per key. Against the target, the upsert only writes when the incoming LSN is newer
   (`WHERE excluded._lsn > customers._lsn`).
3. **Deletes leave a tombstone.** The row stays with `_deleted = 1` and its LSN, so a late update with an older LSN loses.
   A view (`customers_current`) hides tombstones from readers.

The merge and the checkpoint (last raw row processed) are written in **one transaction**, so a crash mid-batch leaves
nothing half-done; the batch is just processed again.

## Results

The demo simulates a `customers` table with 6,000 changes (inserts, updates, deletes, and deleted ids coming back),
delivers them with 8% duplicates, reordering, 3% stragglers that fall far behind, and one replayed batch, then runs four
strategies against the same delivery and compares each result with the real source table.

```
$ cdcmerge demo
CDC merge demo: 6000 source changes -> 6729 delivered in 27 micro-batches
  duplicates 729 (incl. one redelivered batch) | 201 events arrived after a newer change to the same key
  source table ends with 499 live customers

  strategy                                      correct  missing  zombie  stale
  -----------------------------------------------------------------------------
  1. naive: apply in arrival order                  475        7       3     17
  2. dedup + latest per batch, no LSN guard         495        0       6      4
  3. + LSN guard, hard deletes                      499        0       6      0
  4. + tombstones (full pipeline)                   499        0       0      0
  zombie = deleted in the source but still in the target; stale = row present with old values

Full pipeline guarantees
  replay every batch again, table unchanged:        yes
  crash mid-merge then retry, same table:           yes
  batches delivered in random order, same table:    yes
  older changes collapsed inside a batch:           1253
  late changes refused by the LSN guard:            42

Tombstone retention (late updates arrive after tombstones are purged)
  purge everything right away: 322 deleted customers come back
  purge only below (max LSN - max lateness): 0 come back
```

Each row adds one rule, and each rule removes one kind of error:

- **Naive** gets 24 rows wrong: lost rows, deleted customers back from the dead, and stale values.
- **Dedup + latest per batch** fixes everything that stays within one batch, but a straggler that lands in a later
  batch still overwrites newer data (4 stale rows) and brings back deleted rows (6 zombies).
- **LSN guard** stops stale overwrites, but with hard deletes there is nothing left to compare a late update against,
  so it re-inserts the deleted row (6 zombies).
- **Tombstones** close that last gap: 0 wrong rows.

The last block shows the cost of tombstones: you have to keep them. Purge them too soon and every late update for a
deleted customer recreates it. Purge only below `max LSN - max lateness you accept`, and nothing comes back.

## Run it

```bash
git clone https://github.com/Adharsha07/cdc-merge-pipeline
cd cdc-merge-pipeline
pip install -e ".[dev]"

cdcmerge demo          # the comparison above
cdcmerge demo --json   # headline numbers as JSON
cdcmerge check         # exit 1 unless the full pipeline is exact, idempotent and crash-safe (used in CI)
cdcmerge sql           # the Snowflake version
pytest -q              # 101 tests, including 30 randomized delivery scenarios
```

Standard library only (`sqlite3` with JSON and window functions). Python 3.10 to 3.12.

## Layout

| File | What it holds |
|---|---|
| `src/cdcmerge/events.py` | `ChangeEvent`: op (`c`/`u`/`d`), key, LSN, row image; validation and JSON |
| `src/cdcmerge/source.py` | Simulated source table and its change log, plus the true final state |
| `src/cdcmerge/delivery.py` | At-least-once, out-of-order delivery: duplicates, reordering, stragglers, replayed batches |
| `src/cdcmerge/store.py` | SQLite schema: `raw_events`, `customers` (with `_lsn`, `_deleted`), `customers_current`, `checkpoints` |
| `src/cdcmerge/pipeline.py` | Landing, the merge SQL, checkpointing, crash simulation, tombstone purge |
| `src/cdcmerge/naive.py` | The apply-as-it-arrives baseline |
| `src/cdcmerge/verify.py` | Diff against the source (missing, zombie, stale) and a table fingerprint |
| `src/cdcmerge/experiment.py` | Runs all strategies plus the replay, crash, shuffle and purge checks |
| `src/cdcmerge/snowflake.sql` | Streams + tasks + `MERGE` version of the same pipeline |

The core of the merge:

```sql
INSERT INTO customers (id, name, email, tier, _lsn, _deleted)
SELECT key, json_extract(payload, '$.name'), json_extract(payload, '$.email'),
       json_extract(payload, '$.tier'), lsn, CASE WHEN op = 'd' THEN 1 ELSE 0 END
FROM (
    SELECT key, op, lsn, payload,
           ROW_NUMBER() OVER (PARTITION BY key ORDER BY lsn DESC, seq DESC) AS rn
    FROM raw_events
    WHERE seq > :from_seq AND seq <= :to_seq
)
WHERE rn = 1
ON CONFLICT (id) DO UPDATE SET
    name = excluded.name, email = excluded.email, tier = excluded.tier,
    _lsn = excluded._lsn, _deleted = excluded._deleted
WHERE excluded._lsn > customers._lsn
```

## Mapping to Snowflake: streams + tasks + MERGE

| This repo (SQLite) | Snowflake |
|---|---|
| `raw_events` landing table | Raw table loaded by Snowpipe / Snowpipe Streaming or the Kafka connector |
| `checkpoints.last_seq` | A **stream** on the raw table (`APPEND_ONLY = TRUE`): it remembers which rows were consumed |
| Merge + checkpoint in one transaction | Reading the stream inside a committed `MERGE` advances its offset; a failed `MERGE` leaves it where it was |
| `CdcPipeline.merge()` on a schedule | A **task** with `WHEN SYSTEM$STREAM_HAS_DATA(...)` that runs the `MERGE` |
| `ROW_NUMBER() ... WHERE rn = 1` | `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY lsn DESC) = 1` |
| `ON CONFLICT ... WHERE excluded._lsn > _lsn` | `WHEN MATCHED AND s.lsn > t._lsn THEN UPDATE` |
| `INSERT OR IGNORE` on `event_id` | Snowflake does not enforce UNIQUE, so dedup happens in the `QUALIFY`; the LSN guard makes any copy harmless |
| Tombstones + `customers_current` view | `_deleted` flag + a view (or a dynamic table) for readers |
| `safe_purge_lsn` | A scheduled cleanup that only removes tombstones older than your lateness window |

Run `cdcmerge sql` for the full script. Alternatives worth knowing: **Dynamic Tables** can replace the stream + task
pair for simpler cases, and Fivetran or Debezium-to-Snowflake setups often land a "history" table and run this same
`MERGE` downstream (dbt incremental models with `unique_key` and a `_lsn` filter do the same job).

## Limits

The source and the delivery are simulated so the result can be checked against the truth. Events carry the full row
after the change; if your connector sends only changed columns, the merge needs a `COALESCE` per column or a full-row
lookup. LSNs are assumed comparable across the whole table (true for one source database; with several sources, order by
`(source, lsn)` and keep a version per source).
