-- `MODIFY TTL` to a shift of the old rows TTL must not shift the stale TTL bounds of a part whose TTL
-- source column was dropped and added again with another DEFAULT: the regular rewrite reads the new
-- value of the column and keeps the row.
-- This is an end-to-end check of the user-visible scenario. Here the `DROP COLUMN` mutation finishes
-- before `MODIFY TTL`, so the fast path is rejected because the part no longer stores the column.
-- The `getValueUpdatedColumns` guard in `MutateTask` covers a part that still lags the drop while
-- `MATERIALIZE TTL` runs, e.g. one inserted with the old metadata but committed after the drop mutation
-- took its version, which cannot be reproduced deterministically here.

SET alter_sync = 2, mutations_sync = 2;

DROP TABLE IF EXISTS t_ttl_pending_drop;

CREATE TABLE t_ttl_pending_drop
(
    id UInt64,
    d DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY id
TTL d + INTERVAL 300 DAY
SETTINGS min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0;

INSERT INTO t_ttl_pending_drop VALUES (1, now('UTC') - INTERVAL 100 DAY);
ALTER TABLE t_ttl_pending_drop REMOVE TTL;
ALTER TABLE t_ttl_pending_drop DROP COLUMN d;
ALTER TABLE t_ttl_pending_drop ADD COLUMN d DateTime('UTC') DEFAULT toDateTime('2100-01-01 00:00:00', 'UTC');
ALTER TABLE t_ttl_pending_drop MODIFY TTL d + INTERVAL 10 DAY;

SELECT id, d FROM t_ttl_pending_drop ORDER BY id;

DROP TABLE t_ttl_pending_drop;
