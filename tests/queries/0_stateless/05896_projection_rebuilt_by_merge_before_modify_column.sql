-- Tags: no-parallel, no-fasttest
-- no-parallel: the failpoint holds the mutations of every table
-- no-fasttest: the test uses a failpoint
-- `max_bytes_to_merge_at_max_space_in_pool = 1`: only `OPTIMIZE` merges the parts

-- A merge that runs before the mutation of a `MODIFY COLUMN` that changes the type of a column writes the column with the new
-- type, and the mutation then finds the new type in the merged part. A merged projection part kept the values computed with the
-- old type after the mutation, so the merge rebuilds a projection that computes from the column.

DROP TABLE IF EXISTS t_merge;
DROP TABLE IF EXISTS t_merge_absent;

CREATE TABLE t_merge (id UInt64, dt DateTime('UTC'), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_merge SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(3);
INSERT INTO t_merge SELECT number + 3, toDateTime('2026-01-01 03:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(2);

-- A part that does not store the column, as it predates `ADD COLUMN ... DEFAULT`, computed the projection from the default.
CREATE TABLE t_merge_absent (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
         max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_merge_absent SELECT number FROM numbers(3);
INSERT INTO t_merge_absent SELECT number + 3 FROM numbers(2);
ALTER TABLE t_merge_absent ADD COLUMN dt DateTime('UTC') DEFAULT toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL id HOUR;
ALTER TABLE t_merge_absent ADD PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h);
ALTER TABLE t_merge_absent MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;
ALTER TABLE t_merge MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_merge_absent MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
OPTIMIZE TABLE t_merge FINAL;
OPTIMIZE TABLE t_merge_absent FINAL;
SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;

-- Wait for the mutation of `MODIFY COLUMN`: the merged part already has the projection, so this mutation does not rebuild it.
ALTER TABLE t_merge MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_merge_absent MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table IN ('t_merge', 't_merge_absent') AND active;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_merge GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_merge GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_merge_absent GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_merge_absent GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

DROP TABLE t_merge;
DROP TABLE t_merge_absent;
