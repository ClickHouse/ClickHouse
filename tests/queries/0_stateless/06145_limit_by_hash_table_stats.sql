-- Random settings limits: index_granularity=(8192, None); index_granularity_bytes=(10485760, None)
-- A repeated `LIMIT BY` presizes its hash table for the number of groups that its previous runs recorded in the
-- hash table statistics, checked through `AggregationPreallocatedElementsInHashTables`; 650e3 groups exceed the
-- 500e3 preallocation bound. The first run records them under a cheap gate key, the second hashes the plan and
-- records them under the full key, and the third presizes, so each case runs three times. A run that a consumer
-- stopped, a pushed-down limit, a spill, or several transforms over one step record nothing.

SET enable_parallel_replicas = 0;
SET collect_hash_table_stats_during_aggregation = 1;
SET max_size_to_preallocate_for_aggregation = 1000000000000;
SET max_bytes_before_external_limit_by = 0, max_bytes_ratio_before_external_limit_by = 0;

DROP TABLE IF EXISTS t_06145;
CREATE TABLE t_06145 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_06145 SELECT number, number FROM numbers(650000);

SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) SETTINGS log_comment = 'q06145_01_cold';
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) SETTINGS log_comment = 'q06145_02_warm';
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) SETTINGS log_comment = 'q06145_02b_hot';

-- The same `LIMIT BY` under a consumer that stops it, and under a pushed-down limit.
SELECT k FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) WHERE v % 3 = 0 LIMIT 10 FORMAT Null SETTINGS log_comment = 'q06145_03_stopped';
SELECT k FROM t_06145 LIMIT 1 BY k LIMIT 10 FORMAT Null SETTINGS log_comment = 'q06145_04_limit_hint';

-- A spill threshold that cannot hold the presized table: no presize, and the spilled run records nothing.
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) SETTINGS max_bytes_before_external_limit_by = 1000000, log_comment = 'q06145_05_spill';
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) SETTINGS log_comment = 'q06145_06_after_spill';

-- The transform that can spill, under a threshold that it never reaches.
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 2 BY k) SETTINGS max_bytes_before_external_limit_by = 10000000000, log_comment = 'q06145_07_external_cold';
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 2 BY k) SETTINGS max_bytes_before_external_limit_by = 10000000000, log_comment = 'q06145_08_external_warm';
SELECT count(), sum(k), sum(v) FROM (SELECT k, v FROM t_06145 LIMIT 2 BY k) SETTINGS max_bytes_before_external_limit_by = 10000000000, log_comment = 'q06145_08b_external_hot';

-- Two identical `LIMIT BY` subtrees in one plan (both read `k` and `v`): the first reads its whole input, the second
-- is stopped by its `LIMIT`.
SELECT count(), max(v) FROM
(
    SELECT k, v FROM (SELECT k, v FROM t_06145 LIMIT 3 BY k)
    UNION ALL
    SELECT k, v FROM (SELECT k, v FROM t_06145 LIMIT 3 BY k) WHERE v % 3 = 0 LIMIT 10
) SETTINGS max_block_size = 8192, log_comment = 'q06145_09_union_cold';
SELECT count(), max(v) FROM
(
    SELECT k, v FROM (SELECT k, v FROM t_06145 LIMIT 3 BY k)
    UNION ALL
    SELECT k, v FROM (SELECT k, v FROM t_06145 LIMIT 3 BY k) WHERE v % 3 = 0 LIMIT 10
) SETTINGS max_block_size = 8192, log_comment = 'q06145_10_union_warm';
SELECT count(), max(v) FROM
(
    SELECT k, v FROM (SELECT k, v FROM t_06145 LIMIT 3 BY k)
    UNION ALL
    SELECT k, v FROM (SELECT k, v FROM t_06145 LIMIT 3 BY k) WHERE v % 3 = 0 LIMIT 10
) SETTINGS max_block_size = 8192, log_comment = 'q06145_10b_union_hot';

-- A materialized view reads every inserted block as query-local data, which keeps no statistics.
DROP TABLE IF EXISTS src_06145;
DROP TABLE IF EXISTS dst_06145;
DROP TABLE IF EXISTS mv_06145;
CREATE TABLE src_06145 (k UInt64, v UInt64) ENGINE = Null;
CREATE TABLE dst_06145 (k UInt64, v UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_06145 TO dst_06145 AS SELECT k, v FROM src_06145 LIMIT 1 BY k;
INSERT INTO src_06145 SELECT number, number FROM numbers(650000) SETTINGS max_block_size = 1000000, min_insert_block_size_rows = 1000000, max_insert_threads = 1, max_threads = 1, log_comment = 'q06145_11_mv_cold';
INSERT INTO src_06145 SELECT number, number FROM numbers(650000) SETTINGS max_block_size = 1000000, min_insert_block_size_rows = 1000000, max_insert_threads = 1, max_threads = 1, log_comment = 'q06145_12_mv_warm';
INSERT INTO src_06145 SELECT number, number FROM numbers(650000) SETTINGS max_block_size = 1000000, min_insert_block_size_rows = 1000000, max_insert_threads = 1, max_threads = 1, log_comment = 'q06145_12b_mv_hot';

-- A consumer that stops the `LIMIT BY` after more than 500e3 groups: the stopped run records nothing.
SELECT k FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) WHERE rowNumberInAllBlocks() = 600000 LIMIT 1 FORMAT Null SETTINGS max_threads = 1, max_block_size = 8192, log_comment = 'q06145_13_stopped_late_1';
SELECT k FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) WHERE rowNumberInAllBlocks() = 600000 LIMIT 1 FORMAT Null SETTINGS max_threads = 1, max_block_size = 8192, log_comment = 'q06145_14_stopped_late_2';
SELECT k FROM (SELECT k, v FROM t_06145 LIMIT 1 BY k) WHERE rowNumberInAllBlocks() = 600000 LIMIT 1 FORMAT Null SETTINGS max_threads = 1, max_block_size = 8192, log_comment = 'q06145_14b_stopped_late_3';

-- A pushed-down limit keeps no statistics, even one above the number of groups, where the input is read whole.
SELECT k FROM t_06145 LIMIT 1 BY k LIMIT 1000000 FORMAT Null SETTINGS log_comment = 'q06145_15_limit_hint_whole_1';
SELECT k FROM t_06145 LIMIT 1 BY k LIMIT 1000000 FORMAT Null SETTINGS log_comment = 'q06145_16_limit_hint_whole_2';
SELECT k FROM t_06145 LIMIT 1 BY k LIMIT 1000000 FORMAT Null SETTINGS log_comment = 'q06145_16b_limit_hint_whole_3';

-- Per-partition `LIMIT BY` transforms each see a part of the groups and keep no statistics.
DROP TABLE IF EXISTS t_06145_part;
CREATE TABLE t_06145_part (k UInt64) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY tuple();
INSERT INTO t_06145_part SELECT number FROM numbers(1020000);
SELECT count() FROM (SELECT k FROM t_06145_part LIMIT 1 BY k) SETTINGS max_threads = 2, log_comment = 'q06145_17_partitions_1';
SELECT count() FROM (SELECT k FROM t_06145_part LIMIT 1 BY k) SETTINGS max_threads = 2, log_comment = 'q06145_18_partitions_2';
SELECT count() FROM (SELECT k FROM t_06145_part LIMIT 1 BY k) SETTINGS max_threads = 2, log_comment = 'q06145_18b_partitions_3';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AggregationPreallocatedElementsInHashTables'], ProfileEvents['ExternalLimitByWritePart'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'q06145\_%'
ORDER BY log_comment;

DROP TABLE mv_06145;
DROP TABLE dst_06145;
DROP TABLE src_06145;
DROP TABLE t_06145_part;
DROP TABLE t_06145;
