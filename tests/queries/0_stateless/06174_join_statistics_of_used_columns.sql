-- Join planning loads the column statistics only of the columns it uses: the join keys, the columns of the
-- conditions of a read, the keys of an aggregation, and the `String` columns of the right side of a hash join.
-- Each query runs twice, and the second run counts one statistics cache lookup per part and column.

SET use_statistics = 1, materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto';
SET collect_hash_table_stats_during_joins = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;
SET enable_join_runtime_filters = 0, join_algorithm = 'hash';

DROP TABLE IF EXISTS wide;
DROP TABLE IF EXISTS wide_small;
DROP TABLE IF EXISTS dim;
DROP TABLE IF EXISTS big;
DROP TABLE IF EXISTS payload_stats;

CREATE TABLE wide
(
    k UInt64,
    s1 String, s2 String, s3 String, s4 String, s5 String, s6 String, s7 String, s8 String,
    n1 UInt64, n2 UInt64, n3 UInt64, n4 UInt64, n5 UInt64, n6 UInt64, n7 UInt64, n8 UInt64
)
ENGINE = MergeTree PARTITION BY k % 4 ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';

CREATE TABLE wide_small
(
    k UInt64,
    s1 String, s2 String, s3 String, s4 String, s5 String, s6 String, s7 String, s8 String,
    n1 UInt64, n2 UInt64, n3 UInt64, n4 UInt64, n5 UInt64, n6 UInt64, n7 UInt64, n8 UInt64
)
ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE dim (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE big (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE payload_stats (k UInt64, n UInt64 STATISTICS(basic, uniq_v2)) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';

INSERT INTO wide SELECT number, toString(number), toString(number + 1), toString(number + 2), toString(number + 3), toString(number + 4),
    toString(number + 5), toString(number + 6), toString(number + 7), number, number + 1, number + 2, number + 3, number + 4, number + 5,
    number + 6, number + 7 FROM numbers(1000);
INSERT INTO wide_small SELECT * FROM wide WHERE k < 100;
INSERT INTO dim SELECT number FROM numbers(100);
INSERT INTO big SELECT number FROM numbers(10000);
INSERT INTO payload_stats SELECT number, number FROM numbers(1000);

SELECT table, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

-- 4 parts of `wide` x `k` + 1 part of `dim` x `k`.
SELECT * FROM wide JOIN dim ON wide.k = dim.k FORMAT Null SETTINGS log_comment = 'used_columns_warmup';
SELECT * FROM wide JOIN dim ON wide.k = dim.k FORMAT Null SETTINGS log_comment = 'used_columns_wide_probe';

-- 4 parts of `wide` x the aggregation key `n1` + 1 part of `dim` x `k`.
SELECT count() FROM
(
    SELECT n1, any(s1) AS a1, any(s2) AS a2, any(s3) AS a3, any(s4) AS a4, any(s5) AS a5, any(s6) AS a6, any(s7) AS a7, any(s8) AS a8
    FROM wide GROUP BY n1
) AS sub
JOIN dim ON sub.n1 = dim.k
WHERE length(a1) + length(a2) + length(a3) + length(a4) + length(a5) + length(a6) + length(a7) + length(a8) >= 0
FORMAT Null SETTINGS log_comment = 'used_columns_warmup';
SELECT count() FROM
(
    SELECT n1, any(s1) AS a1, any(s2) AS a2, any(s3) AS a3, any(s4) AS a4, any(s5) AS a5, any(s6) AS a6, any(s7) AS a7, any(s8) AS a8
    FROM wide GROUP BY n1
) AS sub
JOIN dim ON sub.n1 = dim.k
WHERE length(a1) + length(a2) + length(a3) + length(a4) + length(a5) + length(a6) + length(a7) + length(a8) >= 0
FORMAT Null SETTINGS log_comment = 'used_columns_group_by';

-- 4 parts of `wide` x (`k`, `s1` of the filter) + 1 part of `dim` x `k`.
SELECT * FROM wide JOIN dim ON wide.k = dim.k WHERE wide.s1 != 'x' FORMAT Null SETTINGS optimize_move_to_prewhere = 0, log_comment = 'used_columns_warmup';
SELECT * FROM wide JOIN dim ON wide.k = dim.k WHERE wide.s1 != 'x' FORMAT Null SETTINGS optimize_move_to_prewhere = 0, log_comment = 'used_columns_filter';

-- `wide_small` is the right side: 1 part of `big` x `k` + 1 part of `wide_small` x (`k` + 8 `String` columns for the row store).
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS log_comment = 'used_columns_warmup';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS log_comment = 'used_columns_build_side';

-- Without the row store: 1 part of `big` x `k` + 1 part of `wide_small` x `k`.
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS enable_hash_join_row_store = 0, log_comment = 'used_columns_warmup';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS enable_hash_join_row_store = 0, log_comment = 'used_columns_build_side_no_row_store';

-- Not reordered: the physical join estimates its right side for the 8 `String` columns of 1 part of `wide_small`.
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS query_plan_optimize_join_order_limit = 0, log_comment = 'used_columns_warmup';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS query_plan_optimize_join_order_limit = 0, log_comment = 'used_columns_not_reordered';

-- The subquery projection renames `n1`: 4 parts of `wide` x (`k`, `n1`) + 1 part of `dim` x `k` + 1 part of `big` x `k`.
SELECT * FROM (SELECT wide.n1 AS wn, wide.n2 AS wn2 FROM wide JOIN dim ON wide.k = dim.k) AS sub JOIN big ON sub.wn = big.k
FORMAT Null SETTINGS query_plan_merge_expression_into_join = 1, enable_hash_join_row_store = 0, log_comment = 'used_columns_warmup';
SELECT * FROM (SELECT wide.n1 AS wn, wide.n2 AS wn2 FROM wide JOIN dim ON wide.k = dim.k) AS sub JOIN big ON sub.wn = big.k
FORMAT Null SETTINGS query_plan_merge_expression_into_join = 1, enable_hash_join_row_store = 0, log_comment = 'used_columns_renamed_key';

-- The key has no statistics, so the read loads those of all its columns: 1 part of `payload_stats` x `n` + 1 part of `dim` x `k`.
SELECT * FROM payload_stats JOIN dim ON payload_stats.k = dim.k FORMAT Null SETTINGS log_comment = 'used_columns_warmup';
SELECT * FROM payload_stats JOIN dim ON payload_stats.k = dim.k FORMAT Null SETTINGS log_comment = 'used_columns_keys_without_statistics';

-- A filtered right side: 1 part of `big` x `k` + 1 part of `wide_small` x (`k`, `n1` of the filter) + its 8 `String` columns.
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k WHERE wide_small.n1 > 5 FORMAT Null SETTINGS optimize_move_to_prewhere = 0, log_comment = 'used_columns_warmup';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k WHERE wide_small.n1 > 5 FORMAT Null SETTINGS optimize_move_to_prewhere = 0, log_comment = 'used_columns_build_side_filter';

-- Under a throwing read limit, the same as without it: 10 with the row store, 2 without.
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS max_rows_to_read = 1000000000, read_overflow_mode = 'throw', log_comment = 'used_columns_warmup';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS max_rows_to_read = 1000000000, read_overflow_mode = 'throw', log_comment = 'used_columns_read_limit';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS max_rows_to_read = 1000000000, read_overflow_mode = 'throw', enable_hash_join_row_store = 0, log_comment = 'used_columns_warmup';
SELECT * FROM big JOIN wide_small ON big.k = wide_small.k FORMAT Null SETTINGS max_rows_to_read = 1000000000, read_overflow_mode = 'throw', enable_hash_join_row_store = 0, log_comment = 'used_columns_read_limit_no_row_store';

SYSTEM FLUSH LOGS query_log;

SELECT replaceOne(log_comment, 'used_columns_', ''), ProfileEvents['StatisticsCacheHits'] + ProfileEvents['StatisticsCacheMisses']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'used_columns_%' AND log_comment != 'used_columns_warmup'
ORDER BY event_time_microseconds;

-- The widths of the right side reuse the analysis of its first estimate under a throwing read limit.
SELECT
    sumIf(ProfileEvents['IndexAnalysisRounds'], log_comment = 'used_columns_read_limit')
        = sumIf(ProfileEvents['IndexAnalysisRounds'], log_comment = 'used_columns_read_limit_no_row_store'),
    sumIf(ProfileEvents['StatisticsCacheHits'] + ProfileEvents['StatisticsCacheMisses'], log_comment = 'used_columns_read_limit')
        > sumIf(ProfileEvents['StatisticsCacheHits'] + ProfileEvents['StatisticsCacheMisses'], log_comment = 'used_columns_read_limit_no_row_store')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('used_columns_read_limit', 'used_columns_read_limit_no_row_store');

DROP TABLE wide;
DROP TABLE wide_small;
DROP TABLE dim;
DROP TABLE big;
DROP TABLE payload_stats;
