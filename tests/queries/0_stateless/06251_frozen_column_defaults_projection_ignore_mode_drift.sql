-- A projection part that misses a column for another reason (an `ALIAS` re-pointed by `ALTER`) is merged
-- directly with `deduplicate_merge_projection_mode = 'ignore'`, but a frozen default of a later column that
-- the projection part does not record must still rebuild the projection: the scan of the columns does not
-- stop at the first missing one.

SET mutations_sync = 2, alter_sync = 2, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_frozen_projection_ignore_drift;

CREATE TABLE t_frozen_projection_ignore_drift
(
    a UInt64, b UInt64, id UInt64, d UInt64, e UInt64,
    aa UInt64 ALIAS d,
    PROJECTION p (SELECT * EXCEPT (d, e), aa ORDER BY (a, b))
)
ENGINE = MergeTree ORDER BY (a, id)
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 128, deduplicate_merge_projection_mode = 'ignore';

INSERT INTO t_frozen_projection_ignore_drift SELECT 1, number % 1000, number, 10, 20 FROM numbers(10000);
ALTER TABLE t_frozen_projection_ignore_drift ADD COLUMN c Int64 DEFAULT -1;
ALTER TABLE t_frozen_projection_ignore_drift MODIFY COLUMN c DEFAULT -2;
ALTER TABLE t_frozen_projection_ignore_drift MODIFY COLUMN aa ALIAS e;

OPTIMIZE TABLE t_frozen_projection_ignore_drift FINAL;

SELECT 'base', c FROM t_frozen_projection_ignore_drift WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 0;
SELECT 'projection', c FROM t_frozen_projection_ignore_drift WHERE a = 1 AND b = 465 GROUP BY c
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_frozen_projection_ignore_drift;
