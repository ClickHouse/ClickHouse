-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: uses the server-global failpoint mt_select_parts_to_mutate_no_free_threads

-- A merge writes the columns under the current names and types, so when a column was given another type and then renamed,
-- the merged part does not tell that a projection of its source part was computed from the old type. The merge has to
-- compute such a projection again, also while the part still has the column under the old name.

SET optimize_read_in_order = 0;

DROP TABLE IF EXISTS t_merge_retype_rename;
-- `max_bytes_to_merge_at_max_space_in_pool = 1` leaves the only merge to `OPTIMIZE ... FINAL`, which ignores it.
CREATE TABLE t_merge_retype_rename (id UInt64, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_merge_retype_rename SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(3);
INSERT INTO t_merge_retype_rename SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(3);
ALTER TABLE t_merge_retype_rename ADD COLUMN h UInt64 DEFAULT toHour(dt);
ALTER TABLE t_merge_retype_rename ADD PROJECTION p (SELECT h, count() GROUP BY h);
ALTER TABLE t_merge_retype_rename MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_merge_retype_rename MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2, alter_sync = 2;

SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;
ALTER TABLE t_merge_retype_rename RENAME COLUMN dt TO x SETTINGS mutations_sync = 0, alter_sync = 0;
OPTIMIZE TABLE t_merge_retype_rename FINAL SETTINGS optimize_throw_if_noop = 1;
SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;

SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merge_retype_rename' AND active;
SELECT 'authoritative', groupArray((h, c)) FROM (SELECT h, count() AS c FROM t_merge_retype_rename GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 0;
SELECT 'projection after the merge', groupArray((h, c)) FROM (SELECT h, count() AS c FROM t_merge_retype_rename GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_merge_retype_rename;
