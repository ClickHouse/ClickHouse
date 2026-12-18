-- The dynamic top-K threshold of ORDER BY ... LIMIT n BY ... LIMIT m is the sort value at which LIMIT BY has kept m rows.

-- Disable force_primary_key_reverse_order: the test checks the marks skipped by the top-K threshold, which depend on the sorting key direction
SET force_primary_key_reverse_order = 0;
SET use_query_condition_cache = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000;
SET use_skip_indexes_for_top_k = 1, use_skip_indexes_on_data_read = 1;
-- The stateless-test profile sets max_rows_to_read, and a throwing row limit disables skip indexes on data read.
SET max_rows_to_read = 0, max_rows_to_read_leaf = 0;
SET allow_prefetched_read_pool_for_local_filesystem = 0, allow_prefetched_read_pool_for_remote_filesystem = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;

DROP TABLE IF EXISTS t_sorted;
DROP TABLE IF EXISTS t_parts;
DROP TABLE IF EXISTS t_zero;

-- k = id. The 300 rows with the least k are in one group of g, and every other row is its own group.
-- The 10th least k is 9 and every block of 5 rows has a row of the first group, but LIMIT 1 BY g has
-- kept 10 rows only at k = 308.
CREATE TABLE t_sorted (id UInt64, k UInt64, g UInt64, h UInt64, INDEX k_minmax k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 5;

INSERT INTO t_sorted SELECT number, number, if(number < 300, 0, number), intDiv(number, 100) FROM numbers(1000);

SET max_threads = 1, max_block_size = 5;

SELECT 'one group has the least values';
SELECT k FROM t_sorted ORDER BY k LIMIT 1 BY g LIMIT 10;

SELECT 'threshold skips marks';
SELECT k FROM t_sorted ORDER BY k LIMIT 1 BY g LIMIT 10 FORMAT Null SETTINGS log_comment = '06100_limit_1_by';
SELECT k FROM t_sorted ORDER BY k LIMIT 2 BY h LIMIT 5 FORMAT Null SETTINGS log_comment = '06100_limit_2_by';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows < 1000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment LIKE '06100_limit_%_by' AND type = 'QueryFinish'
ORDER BY log_comment;

SELECT 'two rows of each group';
SELECT k FROM t_sorted ORDER BY k LIMIT 2 BY h LIMIT 5;

SELECT 'group is not a column of the sort';
SELECT k FROM t_sorted ORDER BY k LIMIT 1 BY g % 7 LIMIT 3;

-- 4 parts, each with every 4th value of k in a shuffled order.
CREATE TABLE t_parts (id UInt64, k UInt64, g UInt64, d UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 5;

SYSTEM STOP MERGES t_parts;
INSERT INTO t_parts SELECT number, (number * 7919) % 1000 AS k, if(k < 300, 0, k), if(k >= 700, 0, k) FROM numbers(1000) WHERE number % 4 = 0;
INSERT INTO t_parts SELECT number, (number * 7919) % 1000 AS k, if(k < 300, 0, k), if(k >= 700, 0, k) FROM numbers(1000) WHERE number % 4 = 1;
INSERT INTO t_parts SELECT number, (number * 7919) % 1000 AS k, if(k < 300, 0, k), if(k >= 700, 0, k) FROM numbers(1000) WHERE number % 4 = 2;
INSERT INTO t_parts SELECT number, (number * 7919) % 1000 AS k, if(k < 300, 0, k), if(k >= 700, 0, k) FROM numbers(1000) WHERE number % 4 = 3;

SET max_threads = 4;

SELECT 'streams share the groups';
SELECT k FROM t_parts ORDER BY k LIMIT 1 BY g LIMIT 10;
SELECT 'desc offset';
SELECT k FROM t_parts ORDER BY k DESC LIMIT 1 BY d LIMIT 4 OFFSET 1;

-- g is 0. and -0. in turn, which are one group, and 1. in the last row.
CREATE TABLE t_zero (id UInt64, k UInt64, g Float64)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 2;

INSERT INTO t_zero SELECT number, number, if(number = 1000, 1., if(number % 2, reinterpretAsFloat64(toUInt64(9223372036854775808)), 0.))
FROM numbers(1001);

SELECT 'negative zero is in the group of zero';
SELECT k FROM t_zero ORDER BY k LIMIT 1 BY g LIMIT 2 SETTINGS max_threads = 1, max_block_size = 2;

-- Both queries name the LIMIT BY column x. The first query has a group per row, and the second has two groups.
SELECT 'the query condition cache is not shared with another LIMIT BY expression';
SET max_threads = 1, max_block_size = 2, use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1;
SELECT groupArray(k) FROM (SELECT k FROM (SELECT id, k, toUInt64(k % 1001) AS x FROM t_zero) WHERE id != 99999 ORDER BY k, x LIMIT 1 BY x LIMIT 2);
SELECT groupArray(k) FROM (SELECT k FROM (SELECT id, k, intDiv(k, 1000) AS x FROM t_zero) WHERE id != 99999 ORDER BY k, x LIMIT 1 BY x LIMIT 2);

DROP TABLE t_sorted;
DROP TABLE t_parts;
DROP TABLE t_zero;
