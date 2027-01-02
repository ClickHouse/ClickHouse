-- Tags: no-fasttest, no-parallel
-- Tag no-fasttest: failpoints
-- Tag no-parallel: SYSTEM ENABLE FAILPOINT is process-wide and pauses the outdated-parts loading of every table

-- A load of an outdated part that started before the table became read-only has already taken the part from the
-- queue but has not registered it. The non-adaptive part reads its granule size from index_granularity, so the
-- setting cannot change until that load is finished.

DROP TABLE IF EXISTS t_granularity_inflight_fixed;
DROP TABLE IF EXISTS t_granularity_inflight;

CREATE TABLE t_granularity_inflight_fixed (a UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_granularity_inflight (a UInt64)
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, old_parts_lifetime = 1000000;

INSERT INTO t_granularity_inflight_fixed SELECT number FROM numbers(20000);
ALTER TABLE t_granularity_inflight ATTACH PARTITION ID 'all' FROM t_granularity_inflight_fixed;

-- The active part is adaptive; its one outdated source part has fixed marks.
OPTIMIZE TABLE t_granularity_inflight FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'outdated_parts', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_granularity_inflight' AND NOT active;

ALTER TABLE t_granularity_inflight MODIFY SETTING table_readonly = 1;
DETACH TABLE t_granularity_inflight;
ATTACH TABLE t_granularity_inflight;

-- Making the table writable starts the loading, which pauses after taking the part from the queue.
SYSTEM ENABLE FAILPOINT merge_tree_load_outdated_parts_pause;
ALTER TABLE t_granularity_inflight MODIFY SETTING table_readonly = 0;
SYSTEM WAIT FAILPOINT merge_tree_load_outdated_parts_pause PAUSE;
ALTER TABLE t_granularity_inflight MODIFY SETTING table_readonly = 1;
ALTER TABLE t_granularity_inflight MODIFY SETTING index_granularity = 8000; -- { serverError READONLY_SETTING }
SYSTEM DISABLE FAILPOINT merge_tree_load_outdated_parts_pause;

-- Once the table is writable, its outdated parts are loaded, and the non-adaptive one is found.
ALTER TABLE t_granularity_inflight MODIFY SETTING table_readonly = 0;
ALTER TABLE t_granularity_inflight MODIFY SETTING index_granularity = 8000; -- { serverError READONLY_SETTING }

SELECT 'total', count(), sum(a) FROM t_granularity_inflight;

DROP TABLE t_granularity_inflight;
DROP TABLE t_granularity_inflight_fixed;
