-- A LIMIT above joins stops the probe-side read once enough rows are joined, also when few rows match:
-- the squashing of every join down the probe side does not hold rows back from the LIMIT.
DROP TABLE IF EXISTS t_probe;
DROP TABLE IF EXISTS t_build;
DROP TABLE IF EXISTS t_dense;
DROP TABLE IF EXISTS t_dense_first;
DROP TABLE IF EXISTS t_many;
DROP TABLE IF EXISTS t_join;
DROP TABLE IF EXISTS t_sorted;
DROP TABLE IF EXISTS t_sorted_build;
CREATE TABLE t_probe (k UInt64, k2 UInt64, v String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
-- one row in 1000 matches: 2000 rows, fewer than min_joined_block_size_rows and min_joined_block_size_bytes
INSERT INTO t_probe SELECT number % 1000, number % 1000, toString(number) FROM numbers(2000000);
CREATE TABLE t_build (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_build VALUES (7, '7');
CREATE TABLE t_dense (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_dense SELECT number FROM numbers(1000);
-- one row in 10 matches in the first 200000 rows: 20000 rows; then none
CREATE TABLE t_dense_first (k UInt64, v String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO t_dense_first SELECT number < 200000 AND number % 10 = 7 ? 7 : 8, toString(number) FROM numbers(2000000) SETTINGS max_insert_threads = 1;
-- one part in the order of the insert, so that the dense rows are read first
OPTIMIZE TABLE t_dense_first FINAL;
CREATE TABLE t_many (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_many SELECT 7 FROM numbers(1000);
CREATE TABLE t_join (k UInt64, marker UInt64) ENGINE = Join(ANY, LEFT, k);
INSERT INTO t_join VALUES (7, 42);
-- one row in 1000 matches, in every range of the primary key and every partition
CREATE TABLE t_sorted (k UInt64, tag UInt64, v String) ENGINE = MergeTree PARTITION BY intDiv(k, 500000) ORDER BY k
SETTINGS index_granularity = 8192;
INSERT INTO t_sorted SELECT number, number % 1000, toString(number) FROM numbers(2000000);
CREATE TABLE t_sorted_build (k UInt64) ENGINE = MergeTree PARTITION BY intDiv(k, 500000) ORDER BY k;
INSERT INTO t_sorted_build SELECT number * 1000 + 7 FROM numbers(2000);

SET max_threads = 4, max_block_size = 8192, min_joined_block_size_rows = 65409, min_joined_block_size_bytes = 524288,
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, enable_parallel_replicas = 0;
-- the free-memory limiter of max_threads could leave one stream, and the partition sharding below needs several
SET max_threads_min_free_memory_per_thread = 0;

-- the output of a join with a split hash table is squashed; lazily read columns would change what the join outputs
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_output';
-- no rows minimum, as with compatibility before 25.7: only min_joined_block_size_bytes squashes
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 100 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    min_joined_block_size_rows = 0, log_comment = '05629_join_limit_stops_reading_bytes_only';
-- a runtime filter thins out the probe input, which is squashed
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, log_comment = '05629_join_limit_stops_reading_input';
-- the probe input of a block nested loop join is squashed
SELECT v FROM t_probe AS p LEFT JOIN t_build AS b ON p.k < b.k WHERE p.k = 7 LIMIT 1 FORMAT Null
SETTINGS log_comment = '05629_join_limit_stops_reading_nested_loop';
-- a filter on both tables between the LIMIT and the join
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k WHERE p.v != b.s LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_filter';
-- the sparse join is on the probe side of another join
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k INNER JOIN t_dense AS d ON p.k2 = d.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_optimize_join_order_limit = 0, log_comment = '05629_join_limit_stops_reading_chain';
-- the sparse join is on the probe side of a block nested loop join
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LEFT JOIN t_dense AS d ON p.k2 < d.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_optimize_join_order_limit = 0, log_comment = '05629_join_limit_stops_reading_nested_loop_chain';
-- the sparse join is below a join with a Join table
SELECT v, d.marker FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k ANY LEFT JOIN t_join AS d ON p.k = d.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_optimize_join_order_limit = 0, log_comment = '05629_join_limit_stops_reading_filled_join';
-- streaming steps between the LIMIT and the join
SELECT DISTINCT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_distinct';
SELECT v, a FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k ARRAY JOIN [1, 2] AS a LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_array_join';
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 1 BY p.k LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_limit_by';
SELECT v FROM (SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k OFFSET 1) LIMIT 1 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_offset';
-- LIMIT AFTER
SELECT v FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 1 AFTER p.k = 7 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    log_comment = '05629_join_limit_stops_reading_limit_range';
-- the probe input of a join split by ranges of the primary key or by partitions is squashed in every shard
SELECT v FROM t_sorted AS p INNER JOIN t_sorted_build AS b ON p.k = b.k WHERE p.tag = 7 LIMIT 1 FORMAT Null
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0,
    max_bytes_before_external_join = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_join_shard_by_pk_ranges = 1, log_comment = '05629_join_limit_stops_reading_pk_ranges';
SELECT v FROM t_sorted AS p INNER JOIN t_sorted_build AS b ON p.k = b.k WHERE p.tag = 7 LIMIT 1 FORMAT Null
SETTINGS join_algorithm = 'parallel_hash', enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0,
    max_bytes_before_external_join = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_join_shard_by_pk_ranges = 0, query_plan_join_shard_by_partitions = 1,
    log_comment = '05629_join_limit_stops_reading_partitions';
-- both joins above are sharded
SELECT countIf(explain LIKE '%Sharding%') > 0
FROM (EXPLAIN actions = 1 SELECT v FROM t_sorted AS p INNER JOIN t_sorted_build AS b ON p.k = b.k WHERE p.tag = 7 LIMIT 1)
SETTINGS join_algorithm = 'hash', enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0,
    max_bytes_before_external_join = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_join_shard_by_pk_ranges = 1;
SELECT countIf(explain LIKE '%Sharding%') > 0
FROM (EXPLAIN actions = 1 SELECT v FROM t_sorted AS p INNER JOIN t_sorted_build AS b ON p.k = b.k WHERE p.tag = 7 LIMIT 1)
SETTINGS join_algorithm = 'parallel_hash', enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0,
    max_bytes_before_external_join = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    query_plan_join_shard_by_pk_ranges = 0, query_plan_join_shard_by_partitions = 1;
-- one probe row joins 1000 build rows
SELECT v FROM t_probe AS p INNER JOIN t_many AS m ON p.k = m.k LIMIT 50000 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, log_comment = '05629_join_limit_stops_reading_multiply';
-- the matches end while the squashing may still hold as many rows as it has released: it does not hold those that the
-- LIMIT needs. The table is read in order, by one stream that does not get ahead of the join: it is slow, or the only thread.
SELECT v FROM (SELECT * FROM t_dense_first WHERE sleepEachRow(0.000001) = 0) AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 16000 FORMAT Null
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    max_streams_for_merge_tree_reading = 1, log_comment = '05629_join_limit_stops_reading_dense_first_output';
SELECT v FROM t_dense_first AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 16000 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, max_threads = 1,
    log_comment = '05629_join_limit_stops_reading_dense_first_input';
SELECT v FROM t_dense_first AS p LEFT JOIN t_build AS b ON p.k < b.k WHERE p.k = 7 LIMIT 16000 FORMAT Null
SETTINGS max_threads = 1, log_comment = '05629_join_limit_stops_reading_dense_first_nested_loop';
-- the same when a filter, a DISTINCT or another join drops nine joined rows in ten, or when one probe row joins ten build rows;
-- lazily read columns would change how many bytes the squashing holds
SELECT v FROM t_dense_first AS p INNER JOIN t_build AS b ON p.k = b.k WHERE (toUInt64(p.v) + length(b.s)) % 100 = 8 LIMIT 1600 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, max_threads = 1, query_plan_optimize_lazy_materialization = 0,
    log_comment = '05629_join_limit_stops_reading_dense_first_filter';
SELECT DISTINCT intDiv(toUInt64(p.v), 100) FROM t_dense_first AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 1600 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, max_threads = 1,
    log_comment = '05629_join_limit_stops_reading_dense_first_distinct';
SELECT v FROM t_dense_first AS p INNER JOIN t_build AS b ON p.k = b.k INNER JOIN t_build AS c ON toUInt64(p.v) % 100 = c.k
WHERE p.k = 7 LIMIT 1600 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 0, max_threads = 1, query_plan_optimize_join_order_limit = 0,
    query_plan_optimize_lazy_materialization = 0, log_comment = '05629_join_limit_stops_reading_dense_first_chain';
SELECT v FROM t_dense_first AS p INNER JOIN (SELECT 7 AS k FROM numbers(10)) AS b ON p.k = b.k LIMIT 170000 FORMAT Null
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, max_threads = 1,
    log_comment = '05629_join_limit_stops_reading_dense_first_multiply';
-- a block nested loop join reads its right input till the end, so a join there squashes its input as without a LIMIT
SELECT min(bs) > 100 FROM
(
    SELECT r.bs AS bs FROM t_build AS b
    LEFT JOIN (SELECT p.k AS k, blockSize() AS bs FROM t_probe AS p INNER JOIN t_build AS d ON p.k = d.k) AS r ON b.k <= r.k
    LIMIT 100000000
)
SETTINGS hash_join_layout = 'serial', enable_join_runtime_filters = 1, max_threads = 1;
-- with the LIMIT out of reach, the squashing grows back to min_joined_block_size_rows
SELECT max(bs) >= 100 FROM (SELECT blockSize() AS bs FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k LIMIT 100000000)
SETTINGS hash_join_layout = 'parallel', enable_join_runtime_filters = 0, query_plan_min_columns_for_join_lazy_indexing = 0,
    min_joined_block_size_rows = 100;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows < 1000000 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '05629_join_limit_stops_reading\_%'
ORDER BY log_comment;

DROP TABLE t_probe;
DROP TABLE t_build;
DROP TABLE t_dense;
DROP TABLE t_dense_first;
DROP TABLE t_many;
DROP TABLE t_join;
DROP TABLE t_sorted;
DROP TABLE t_sorted_build;
