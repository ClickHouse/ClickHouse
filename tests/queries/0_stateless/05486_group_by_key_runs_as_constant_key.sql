-- Random settings limits: index_granularity=(100, None)

-- Blocks whose only `GROUP BY` key, of 2, 4 or 8 bytes or a `FixedString(1)`, holds one value or a few long runs of values
-- are aggregated like a constant key.
-- Most cells compare the result with `optimize_group_by_constant_keys = 0` by `EXCEPT ALL` in both directions and print 0.

SET max_threads = 1;
SET max_threads_min_free_memory_per_thread = 0;
-- Statistics of a prior run of the same query can keep the frozen adaptive cells below from freezing.
SET collect_hash_table_stats_during_aggregation = 0;

SELECT 'one value per block';
SELECT count() FROM
(
    (SELECT * FROM (SELECT intDiv(number, 30000) AS k, count(), sum(number), min(number), max(number), avg(number), uniqExact(number % 1000), sumIf(number, number % 3 = 0), countIf(number % 3 = 0), groupBitmap(toUInt32(number)), sumArray([number, 1]), finalizeAggregation(sumState(number)), sum(nullIf(number % 7, 0)), count(nullIf(number % 7, 0)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 10000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 30000) AS k, count(), sum(number), min(number), max(number), avg(number), uniqExact(number % 1000), sumIf(number, number % 3 = 0), countIf(number % 3 = 0), groupBitmap(toUInt32(number)), sumArray([number, 1]), finalizeAggregation(sumState(number)), sum(nullIf(number % 7, 0)), count(nullIf(number % 7, 0)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 10000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT intDiv(number, 30000) AS k, count(), sum(number), min(number), max(number), avg(number), uniqExact(number % 1000), sumIf(number, number % 3 = 0), countIf(number % 3 = 0), groupBitmap(toUInt32(number)), sumArray([number, 1]), finalizeAggregation(sumState(number)), sum(nullIf(number % 7, 0)), count(nullIf(number % 7, 0)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 10000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 30000) AS k, count(), sum(number), min(number), max(number), avg(number), uniqExact(number % 1000), sumIf(number, number % 3 = 0), countIf(number % 3 = 0), groupBitmap(toUInt32(number)), sumArray([number, 1]), finalizeAggregation(sumState(number)), sum(nullIf(number % 7, 0)), count(nullIf(number % 7, 0)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 10000, optimize_group_by_constant_keys = 1))
);

SELECT 'several runs per block, keys repeating out of order';
SELECT count() FROM
(
    (SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k, count(), sum(number), uniqExact(number % 1000), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k, count(), sum(number), uniqExact(number % 1000), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k, count(), sum(number), uniqExact(number % 1000), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k, count(), sum(number), uniqExact(number % 1000), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'more than eight runs per block';
SELECT count() FROM
(
    (SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 1500) % 7), 32) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 1500) % 7), 32) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 1500) % 7), 32) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 1500) % 7), 32) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'runs, then distinct keys, in one block';
SELECT count() FROM
(
    (SELECT * FROM (SELECT if(number % 20000 < 12000, intDiv(number, 1500), number) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT if(number % 20000 < 12000, intDiv(number, 1500), number) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT if(number % 20000 < 12000, intDiv(number, 1500), number) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT if(number % 20000 < 12000, intDiv(number, 1500), number) AS k, count(), sum(number), groupBitmap(toUInt32(number)) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'UInt8 key';
SELECT count() FROM
(
    (SELECT * FROM (SELECT toUInt8(intDiv(number, 3000) % 200) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT toUInt8(intDiv(number, 3000) % 200) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT toUInt8(intDiv(number, 3000) % 200) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT toUInt8(intDiv(number, 3000) % 200) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'UInt8 key, count only, more than eight runs per block';
SELECT count() FROM
(
    (SELECT * FROM (SELECT toUInt8(intDiv(number, 1500) % 200) AS k, count() FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT toUInt8(intDiv(number, 1500) % 200) AS k, count() FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT toUInt8(intDiv(number, 1500) % 200) AS k, count() FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT toUInt8(intDiv(number, 1500) % 200) AS k, count() FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'Date key';
SELECT count() FROM
(
    (SELECT * FROM (SELECT toDate('2020-01-01') + intDiv(number, 3000) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT toDate('2020-01-01') + intDiv(number, 3000) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT toDate('2020-01-01') + intDiv(number, 3000) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT toDate('2020-01-01') + intDiv(number, 3000) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'Float64 key with -0, 0 and NaN';
SELECT count() FROM
(
    (SELECT * FROM (SELECT reinterpretAsUInt64(k), c, s FROM (SELECT [-0., 0., nan, 1.5][intDiv(number, 3000) % 4 + 1] AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
     EXCEPT ALL
     SELECT * FROM (SELECT reinterpretAsUInt64(k), c, s FROM (SELECT [-0., 0., nan, 1.5][intDiv(number, 3000) % 4 + 1] AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)))
    UNION ALL
    (SELECT * FROM (SELECT reinterpretAsUInt64(k), c, s FROM (SELECT [-0., 0., nan, 1.5][intDiv(number, 3000) % 4 + 1] AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
     EXCEPT ALL
     SELECT * FROM (SELECT reinterpretAsUInt64(k), c, s FROM (SELECT [-0., 0., nan, 1.5][intDiv(number, 3000) % 4 + 1] AS k, count() AS c, sum(number) AS s FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)))
);

SELECT 'FixedString key';
SELECT count() FROM
(
    (SELECT * FROM (SELECT toFixedString(leftPad(toString(intDiv(number, 3000) % 50), 4, '0'), 4) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT toFixedString(leftPad(toString(intDiv(number, 3000) % 50), 4, '0'), 4) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT toFixedString(leftPad(toString(intDiv(number, 3000) % 50), 4, '0'), 4) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT toFixedString(leftPad(toString(intDiv(number, 3000) % 50), 4, '0'), 4) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'no aggregate functions';
SELECT count() FROM
(
    (SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, optimize_group_by_constant_keys = 1))
);

SELECT 'frozen adaptive tables';
SELECT count() FROM
(
    (SELECT * FROM (SELECT intDiv(number, 2000) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 2000) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT intDiv(number, 2000) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 2000) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 1))
);

SELECT 'frozen adaptive tables, count only';
SELECT count() FROM
(
    (SELECT * FROM (SELECT intDiv(number, 2000) AS k, count() FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 2000) AS k, count() FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT intDiv(number, 2000) AS k, count() FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 2000) AS k, count() FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 1))
);

SELECT 'frozen adaptive tables, more than eight runs per block';
SELECT count() FROM
(
    (SELECT * FROM (SELECT intDiv(number, 700) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 700) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT intDiv(number, 700) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 700) AS k, count(), sum(number) FROM numbers_mt(1000000) GROUP BY k SETTINGS max_threads = 4, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, optimize_group_by_constant_keys = 1))
);

-- Part `p` holds keys `4p` to `4p + 20` in runs of 10000 rows, so `GROUP BY k LIMIT 3` refuses new keys in the middle
-- of the streams; every returned key must carry the values of the full `GROUP BY`. Plan-based parallel replicas undercount
-- them also with the setting off: https://github.com/ClickHouse/ClickHouse/issues/122607
SELECT 'GROUP BY LIMIT keeps exact keys';
DROP TABLE IF EXISTS t_key_runs_kept;
CREATE TABLE t_key_runs_kept (p UInt8, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_key_runs_kept SELECT 0, intDiv(number, 10000), number FROM numbers(210000) SETTINGS max_insert_block_size = 10000000, min_insert_block_size_rows = 10000000, min_insert_block_size_bytes = 0;
INSERT INTO t_key_runs_kept SELECT 1, 4 + intDiv(number, 10000), number + 1000000 FROM numbers(210000) SETTINGS max_insert_block_size = 10000000, min_insert_block_size_rows = 10000000, min_insert_block_size_bytes = 0;
INSERT INTO t_key_runs_kept SELECT 2, 8 + intDiv(number, 10000), number + 2000000 FROM numbers(210000) SETTINGS max_insert_block_size = 10000000, min_insert_block_size_rows = 10000000, min_insert_block_size_bytes = 0;
INSERT INTO t_key_runs_kept SELECT 3, 12 + intDiv(number, 10000), number + 3000000 FROM numbers(210000) SETTINGS max_insert_block_size = 10000000, min_insert_block_size_rows = 10000000, min_insert_block_size_bytes = 0;
SELECT count(), countIf(lim.c != f.c OR lim.s != f.s OR lim.b != f.b)
FROM (SELECT k, count() AS c, sum(v) AS s, groupBitmap(v) AS b FROM t_key_runs_kept GROUP BY k LIMIT 3) AS lim
INNER JOIN (SELECT k, count() AS c, sum(v) AS s, groupBitmap(v) AS b FROM t_key_runs_kept GROUP BY k) AS f ON lim.k = f.k
SETTINGS enable_group_by_top_k_optimization = 0, max_threads = 4, max_block_size = 65536, optimize_trivial_group_by_limit_query = 1, exact_rows_before_limit = 0, optimize_aggregation_in_order = 0, optimize_group_by_constant_keys = 1,
    parallel_replicas_plan_based = 0;
DROP TABLE t_key_runs_kept;

-- Four runs of 1024 rows in one block; each run of the sparse `v` ends with its only non-default values, 1 and 2, so a
-- function that sees the rows out of order returns other values.
SELECT 'sparse argument of order-dependent functions';
DROP TABLE IF EXISTS t_key_runs_sparse;
CREATE TABLE t_key_runs_sparse (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY (k, v)
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1, index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_key_runs_sparse SELECT 1 + intDiv(number, 1024), if(number % 1024 < 1022, 0, number % 1024 - 1021) FROM numbers(4096) SETTINGS max_insert_block_size = 10000000, min_insert_block_size_rows = 10000000, min_insert_block_size_bytes = 0;
SELECT serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_key_runs_sparse' AND column = 'v' AND active;
SELECT count() FROM
(
    (SELECT * FROM (SELECT k, deltaSum(v), groupArray(v), anyLast(v) FROM t_key_runs_sparse GROUP BY k SETTINGS max_block_size = 4096, enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT k, deltaSum(v), groupArray(v), anyLast(v) FROM t_key_runs_sparse GROUP BY k SETTINGS max_block_size = 4096, enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT k, deltaSum(v), groupArray(v), anyLast(v) FROM t_key_runs_sparse GROUP BY k SETTINGS max_block_size = 4096, enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT k, deltaSum(v), groupArray(v), anyLast(v) FROM t_key_runs_sparse GROUP BY k SETTINGS max_block_size = 4096, enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0, optimize_group_by_constant_keys = 1))
);
DROP TABLE t_key_runs_sparse;

-- Compiled from the first execution: the runs add into states created by compiled code.
SELECT 'compiled aggregate functions';
SELECT count() FROM
(
    (SELECT * FROM (SELECT intDiv(number, 3000) AS k, count(), sum(number), avg(number), min(number), max(number), sumIf(number, number % 3 = 0), avg(nullIf(number % 7, 0)), avgWeighted(number, number % 5) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_group_by_constant_keys = 1)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 3000) AS k, count(), sum(number), avg(number), min(number), max(number), sumIf(number, number % 3 = 0), avg(nullIf(number % 7, 0)), avgWeighted(number, number % 5) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_group_by_constant_keys = 0))
    UNION ALL
    (SELECT * FROM (SELECT intDiv(number, 3000) AS k, count(), sum(number), avg(number), min(number), max(number), sumIf(number, number % 3 = 0), avg(nullIf(number % 7, 0)), avgWeighted(number, number % 5) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_group_by_constant_keys = 0)
     EXCEPT ALL
     SELECT * FROM (SELECT intDiv(number, 3000) AS k, count(), sum(number), avg(number), min(number), max(number), sumIf(number, number % 3 = 0), avg(nullIf(number % 7, 0)), avgWeighted(number, number % 5) FROM numbers(300000) GROUP BY k SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, optimize_group_by_constant_keys = 1))
);

-- Blocks of one value or of several keys, also of more than eight runs, with keys of 2, 4 and 8 bytes and `FixedString(1)`,
-- are aggregated in batches of one place per run only with the setting on; with it off they take one place per row. The
-- one-value blocks have `FixedString(1)` and `UInt16` keys: their per-row paths have no consecutive-keys cache, which takes
-- one-place batches for one value on its own. A 1-byte number (`UInt8`) keeps its lookup table, also for one value.
SELECT 'several runs per block, one place per run';
SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_on' FORMAT Null;
SELECT bitShiftLeft(toUInt64(intDiv(number, 3000) % 5), 32) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_off' FORMAT Null;
SELECT bitShiftLeft(toUInt64(intDiv(number, 1500) % 7), 32) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_over_eight_on' FORMAT Null;
SELECT bitShiftLeft(toUInt64(intDiv(number, 1500) % 7), 32) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_over_eight_off' FORMAT Null;
SELECT toUInt8(intDiv(number, 30000)) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 10000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_one_value_uint8_on' FORMAT Null;
SELECT toUInt8(intDiv(number, 30000)) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 10000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_one_value_uint8_off' FORMAT Null;
SELECT toUInt16(intDiv(number, 30000)) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 10000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_one_value_uint16_on' FORMAT Null;
SELECT toUInt16(intDiv(number, 30000)) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 10000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_one_value_uint16_off' FORMAT Null;
SELECT toFixedString(toString(intDiv(number, 30000)), 1) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 10000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_one_value_fixed_string_on' FORMAT Null;
SELECT toFixedString(toString(intDiv(number, 30000)), 1) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 10000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_one_value_fixed_string_off' FORMAT Null;
SELECT toUInt16(intDiv(number, 3000) % 5) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_uint16_on' FORMAT Null;
SELECT toUInt16(intDiv(number, 3000) % 5) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_uint16_off' FORMAT Null;
SELECT toUInt32(intDiv(number, 3000) % 5) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 1, log_comment = '05486_key_runs_uint32_on' FORMAT Null;
SELECT toUInt32(intDiv(number, 3000) % 5) AS k, count(), sum(number) FROM numbers(300000) GROUP BY k
SETTINGS max_block_size = 20000, enable_adaptive_aggregator = 0, optimize_group_by_constant_keys = 0, log_comment = '05486_key_runs_uint32_off' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AggregationOptimizedEqualRangesOfKeys'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment IN ('05486_key_runs_on', '05486_key_runs_off', '05486_key_runs_over_eight_on', '05486_key_runs_over_eight_off',
        '05486_key_runs_one_value_uint8_on', '05486_key_runs_one_value_uint8_off', '05486_key_runs_one_value_uint16_on',
        '05486_key_runs_one_value_uint16_off', '05486_key_runs_one_value_fixed_string_on', '05486_key_runs_one_value_fixed_string_off',
        '05486_key_runs_uint16_on', '05486_key_runs_uint16_off', '05486_key_runs_uint32_on', '05486_key_runs_uint32_off')
ORDER BY log_comment;
