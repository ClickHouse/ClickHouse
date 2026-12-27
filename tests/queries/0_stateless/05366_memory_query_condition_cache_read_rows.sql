-- Tags: no-parallel
-- Tag no-parallel: relies on the entries of the instance-wide query condition cache, which other tests clear.

-- The granules of a `Memory` table skipped by the query condition cache are not scanned, so they are
-- not counted as read and do not count against `max_rows_to_read`.

SET use_query_condition_cache = 1;
SET max_threads = 1;

DROP TABLE IF EXISTS t_memory_qcc_read_rows;
CREATE TABLE t_memory_qcc_read_rows (k UInt64, x UInt8) ENGINE = Memory;
-- Three blocks of 30000 rows; the matching rows are in the tenth granule (of 1024 rows) of the second block.
INSERT INTO t_memory_qcc_read_rows SELECT number, number BETWEEN 40000 AND 40009 FROM numbers(90000) SETTINGS max_block_size = 30000, max_insert_threads = 1;

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, log_comment = '05366_prewhere_1';
SELECT count() FROM t_memory_qcc_read_rows WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, log_comment = '05366_prewhere_2';
-- Only the granule with matches is scanned.
SELECT count() FROM t_memory_qcc_read_rows WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, max_rows_to_read = 10000, read_overflow_mode = 'throw';

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_where_1';
SELECT count() FROM t_memory_qcc_read_rows WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_where_2';
SELECT count() FROM t_memory_qcc_read_rows WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, max_rows_to_read = 10000, read_overflow_mode = 'throw';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05366_prewhere_1', '05366_prewhere_2', '05366_where_1', '05366_where_2') AND event_date >= yesterday()
ORDER BY log_comment;

DROP TABLE t_memory_qcc_read_rows;

-- When the granules that may match hold at least 3/4 of the rows of a block, the block is read whole.
-- One block of 16384 rows; the fourth granule (rows 3072-4095) has no matches.
DROP TABLE IF EXISTS t_memory_qcc_read_rows_most;
CREATE TABLE t_memory_qcc_read_rows_most (k UInt64, x UInt8, s String) ENGINE = Memory;
INSERT INTO t_memory_qcc_read_rows_most SELECT number, number % 5 = 0 AND NOT number BETWEEN 3072 AND 4095, toString(number % 7) FROM numbers(16384) SETTINGS max_block_size = 16384, max_insert_threads = 1;

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows_most WHERE x = 1 SETTINGS use_query_condition_cache = 0;
SELECT count() FROM t_memory_qcc_read_rows_most WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, log_comment = '05366_most_prewhere_1';
SELECT count() FROM t_memory_qcc_read_rows_most WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, log_comment = '05366_most_prewhere_2';

-- A column read after the steps is cut by the rows that passed them.
SELECT count(), sum(k), sum(length(s)) FROM t_memory_qcc_read_rows_most WHERE x = 1 AND s != '3' SETTINGS use_query_condition_cache = 0;
SELECT count(), sum(k), sum(length(s)) FROM t_memory_qcc_read_rows_most WHERE x = 1 AND s != '3' SETTINGS optimize_move_to_prewhere = 1;
SELECT count(), sum(k), sum(length(s)) FROM t_memory_qcc_read_rows_most WHERE x = 1 AND s != '3' SETTINGS optimize_move_to_prewhere = 1;

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows_most WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_most_where_1';
SELECT count() FROM t_memory_qcc_read_rows_most WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_most_where_2';

-- When they hold less, only their rows are read: here the first half of the block has no matches.
DROP TABLE IF EXISTS t_memory_qcc_read_rows_half;
CREATE TABLE t_memory_qcc_read_rows_half (k UInt64, x UInt8) ENGINE = Memory;
INSERT INTO t_memory_qcc_read_rows_half SELECT number, number % 5 = 0 AND number >= 8192 FROM numbers(16384) SETTINGS max_block_size = 16384, max_insert_threads = 1;

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows_half WHERE x = 1 SETTINGS use_query_condition_cache = 0;
SELECT count() FROM t_memory_qcc_read_rows_half WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, log_comment = '05366_half_prewhere_1';
SELECT count() FROM t_memory_qcc_read_rows_half WHERE x = 1 SETTINGS optimize_move_to_prewhere = 1, log_comment = '05366_half_prewhere_2';

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows_half WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_half_where_1';
SELECT count() FROM t_memory_qcc_read_rows_half WHERE x = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_half_where_2';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows, ProfileEvents['QueryConditionCacheHits'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND (log_comment LIKE '05366_most_%' OR log_comment LIKE '05366_half_%') AND event_date >= yesterday()
ORDER BY log_comment;

DROP TABLE t_memory_qcc_read_rows_most;
DROP TABLE t_memory_qcc_read_rows_half;

-- The granules skipped by the entry of the filter of the query are not evaluated by PREWHERE, so they are not
-- recorded for it: the read with PREWHERE and WHERE scans only the second half, and PREWHERE alone counts every row.
DROP TABLE IF EXISTS t_memory_qcc_read_rows_mixed;
CREATE TABLE t_memory_qcc_read_rows_mixed (a UInt8, b UInt8) ENGINE = Memory;
INSERT INTO t_memory_qcc_read_rows_mixed SELECT number % 2, number >= 8192 FROM numbers(16384) SETTINGS max_block_size = 16384, max_insert_threads = 1;

SYSTEM DROP QUERY CONDITION CACHE;

SELECT count() FROM t_memory_qcc_read_rows_mixed WHERE a = 1 AND b = 1 SETTINGS optimize_move_to_prewhere = 0, query_plan_split_filter = 0, query_plan_merge_filters = 0;
SELECT count() FROM t_memory_qcc_read_rows_mixed PREWHERE a = 1 WHERE b = 1 SETTINGS optimize_move_to_prewhere = 0, log_comment = '05366_mixed_2';
SELECT count() FROM t_memory_qcc_read_rows_mixed PREWHERE a = 1 SETTINGS optimize_move_to_prewhere = 0;
SELECT count() FROM t_memory_qcc_read_rows_mixed PREWHERE a = 1 SETTINGS use_query_condition_cache = 0;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows, ProfileEvents['QueryConditionCacheHits'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05366_mixed_2' AND event_date >= yesterday();

DROP TABLE t_memory_qcc_read_rows_mixed;
