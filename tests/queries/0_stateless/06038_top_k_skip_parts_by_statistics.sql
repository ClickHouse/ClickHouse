-- Tags: no-parallel
-- Tag no-parallel: a repeated read relies on the entries the first one wrote to the server-wide query condition cache, which other tests clear
-- `ORDER BY ... LIMIT` reads the parts with the best column statistics first and skips the parts whose
-- statistics show that all their rows lie beyond the top-K threshold. The result must not change.

SET enable_parallel_replicas = 0;
SET serialize_query_plan = 0;
SET use_top_k_dynamic_filtering = 1;
SET use_query_condition_cache = 0;
SET query_plan_max_limit_for_top_k_optimization = 1000;
SET materialize_statistics_on_insert = 1;
-- The prefetched read pools get no statistics refiner.
SET allow_prefetched_read_pool_for_remote_filesystem = 0;
SET allow_prefetched_read_pool_for_local_filesystem = 0;

DROP TABLE IF EXISTS t_top_k_stats;

-- `ts` is not in the sorting key, so only the column statistics of a part bound it.
CREATE TABLE t_top_k_stats (k UInt64, ts DateTime('UTC'), s String)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, auto_statistics_types = 'basic', add_minmax_index_for_numeric_columns = 0,
    enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_top_k_stats;

-- Eight parts of 1000 rows: part `i` holds `ts` from `1000 * i` to `1000 * i + 999`, and the newest part is inserted last.
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(0, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(1000, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(2000, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(3000, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(4000, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(5000, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(6000, 1000);
INSERT INTO t_top_k_stats SELECT number, number, toString(number) FROM numbers(7000, 1000);

-- The first read loads the statistics of the parts it reaches, so the next reads can order the parts by them.
SELECT 'warm-up', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5) SETTINGS max_threads = 1;

SELECT 'desc', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1, log_comment = 'top_k_stats_desc_on';
SELECT 'desc', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0, log_comment = 'top_k_stats_desc_off';
SELECT 'asc', arraySort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1, log_comment = 'top_k_stats_asc_on';
SELECT 'asc', arraySort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0, log_comment = 'top_k_stats_asc_off';

-- Several threads start with the best parts.
SELECT 'desc, 4 threads', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 4, use_statistics_for_top_k = 1;
SELECT 'desc, 4 threads', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 4, use_statistics_for_top_k = 0;

SYSTEM FLUSH LOGS query_log;

-- With the statistics, the parts beyond the threshold are not read; without them, all 8000 rows are.
SELECT log_comment, read_rows < 8000, ProfileEvents['TopKGranulesSkippedByStatistics'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('top_k_stats_desc_on', 'top_k_stats_desc_off', 'top_k_stats_asc_on', 'top_k_stats_asc_off') AND event_date >= yesterday()
ORDER BY log_comment;

-- The skipped parts are recorded in the query condition cache, so a repeated read does not even select them.
SELECT 'cached', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1, log_comment = 'top_k_stats_cache_first';
SELECT 'cached', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1, log_comment = 'top_k_stats_cache_second';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['SelectedParts']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('top_k_stats_cache_first', 'top_k_stats_cache_second') AND event_date >= yesterday()
ORDER BY log_comment;

SYSTEM START MERGES t_top_k_stats;

-- The statistics of a part still count the deleted rows, which only makes its bound looser.
DELETE FROM t_top_k_stats WHERE ts BETWEEN 7998 AND 7999;
SELECT 'deleted', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1;
SELECT 'deleted', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0;

-- A patch part moves a row of the oldest part beyond the bounds of its statistics, so such a read does not use them.
UPDATE t_top_k_stats SET ts = 100000 WHERE k = 5;
SELECT 'patched', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1;
SELECT 'patched', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0;

DROP TABLE t_top_k_stats;

-- One thread per part: the parts are opened before the threshold exists, and the read records those whose bound ends beyond it.
DROP TABLE IF EXISTS t_top_k_stats_wave;

CREATE TABLE t_top_k_stats_wave (k UInt64, ts DateTime('UTC'), s String)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = 10485760, auto_statistics_types = 'basic', add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES t_top_k_stats_wave;

-- Four parts of one granule: only the last one holds the top rows, the others end far below them.
INSERT INTO t_top_k_stats_wave SELECT number, number, toString(number) FROM numbers(0, 100);
INSERT INTO t_top_k_stats_wave SELECT number, number, toString(number) FROM numbers(100, 100);
INSERT INTO t_top_k_stats_wave SELECT number, number, toString(number) FROM numbers(200, 100);
INSERT INTO t_top_k_stats_wave SELECT number, number, toString(number) FROM numbers(1000, 100);

SELECT 'wave', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats_wave WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 4, allow_prefetched_read_pool_for_local_filesystem = 0, allow_prefetched_read_pool_for_remote_filesystem = 0,
    use_statistics_for_top_k = 1, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1, log_comment = 'top_k_stats_wave_first';
SELECT 'wave', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_stats_wave WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 4, allow_prefetched_read_pool_for_local_filesystem = 0, allow_prefetched_read_pool_for_remote_filesystem = 0,
    use_statistics_for_top_k = 1, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1, log_comment = 'top_k_stats_wave_second';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['SelectedParts']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('top_k_stats_wave_first', 'top_k_stats_wave_second') AND event_date >= yesterday()
ORDER BY log_comment;

DROP TABLE t_top_k_stats_wave;

-- Without statistics, the partition min/max index bounds `ts` because the partition key is computed from it.
DROP TABLE IF EXISTS t_top_k_minmax;

CREATE TABLE t_top_k_minmax (k UInt64, ts DateTime('UTC'), s String)
ENGINE = MergeTree PARTITION BY intDiv(toUInt32(ts), 1000) ORDER BY k
SETTINGS index_granularity = 128, auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES t_top_k_minmax;

-- Eight partitions of 1000 rows, the newest inserted last.
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(0, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(1000, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(2000, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(3000, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(4000, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(5000, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(6000, 1000);
INSERT INTO t_top_k_minmax SELECT number, number, toString(number) FROM numbers(7000, 1000);

SELECT 'minmax desc', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1, log_comment = 'top_k_minmax_desc_on';
SELECT 'minmax desc', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0, log_comment = 'top_k_minmax_desc_off';
SELECT 'minmax asc', arraySort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1, log_comment = 'top_k_minmax_asc_on';
SELECT 'minmax asc', arraySort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0, log_comment = 'top_k_minmax_asc_off';
SELECT 'minmax desc, 4 threads', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 4, use_statistics_for_top_k = 1;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, read_rows < 8000, ProfileEvents['TopKGranulesSkippedByStatistics'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('top_k_minmax_desc_on', 'top_k_minmax_desc_off', 'top_k_minmax_asc_on', 'top_k_minmax_asc_off') AND event_date >= yesterday()
ORDER BY log_comment;

SYSTEM START MERGES t_top_k_minmax;

-- A lightweight delete leaves the min/max index of the part as it was, which only makes its bound looser.
DELETE FROM t_top_k_minmax WHERE ts >= 7998;
SELECT 'minmax deleted', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 1;
SELECT 'minmax deleted', arrayReverseSort(groupArray(toUInt32(ts))) FROM (SELECT ts FROM t_top_k_minmax WHERE s != '' ORDER BY ts DESC LIMIT 5)
SETTINGS max_threads = 1, use_statistics_for_top_k = 0;

DROP TABLE t_top_k_minmax;
