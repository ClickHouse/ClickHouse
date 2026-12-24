-- The number of distinct values estimated from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- tells how often two rows of all rows of the parts hold equal values, not how many values there are. So it is used
-- only for the selectivity of an equi-join over a read that returns all those rows: not for a read with a filter, which
-- can keep the rows with other values than most, and not for the number of groups of a `GROUP BY` or of a `DISTINCT`.
-- A key without a measured number of distinct values takes its row count in a join with such a number, also when the
-- estimator has a guess for it.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_skewed;
DROP TABLE IF EXISTS d_small;
DROP TABLE IF EXISTS fact_basic;
DROP TABLE IF EXISTS dim_basic;

-- 90000 rows with the key 1, then 10000 rows with unique keys: about one value by its size, 10001 values in all.
CREATE TABLE t_skewed (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO t_skewed SELECT number, if(number < 90000, 1, number) FROM numbers(100000);

CREATE TABLE d_small (k UInt32)
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO d_small SELECT number FROM numbers(5000);

SELECT 'Self-joins on the key: 1 if the join is estimated with less than 1024 distinct values of the key, from its compressed size.';
SELECT 'All rows', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_skewed AS a JOIN t_skewed AS b ON a.k = b.k);

SELECT 'The rows with unique keys, selected by the primary key', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM
(
    EXPLAIN SELECT count()
    FROM (SELECT k FROM t_skewed WHERE id >= 90000) AS a
    JOIN (SELECT k FROM t_skewed WHERE id >= 90000) AS b USING (k)
);
SELECT 'They join to', count()
FROM (SELECT k FROM t_skewed WHERE id >= 90000) AS a
JOIN (SELECT k FROM t_skewed WHERE id >= 90000) AS b USING (k);

SELECT 'The keys of a GROUP BY joined with 5000 keys: the estimated rows of the inputs of the join.';
SELECT arraySort(extractAll(arrayStringConcat(groupArray(explain), '\n'), '(?:Left|Right): rows estimated ([^\n]+)'))
FROM (EXPLAIN SELECT count() FROM (SELECT k FROM t_skewed GROUP BY k) AS j JOIN d_small AS d USING (k));
SELECT 'The GROUP BY has', count() FROM (SELECT k FROM t_skewed GROUP BY k);

-- A foreign key with one value in most rows, and a unique key. Both have `basic` statistics, which give no number of
-- distinct values, so the estimator guesses a tenth of the rows for each.
CREATE TABLE fact_basic (id UInt32, k UInt32 CODEC(LZ4) STATISTICS(basic))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
CREATE TABLE dim_basic (k UInt32 STATISTICS(basic))
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO fact_basic SELECT number, if(number < 99000, 1, number % 1000) FROM numbers(100000);
INSERT INTO dim_basic SELECT number FROM numbers(10000);

SELECT 'A foreign key joined with a unique key that has only a guess: the join is as large as the foreign key side.';
SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact_basic JOIN dim_basic USING (k));
SELECT 'It has', count() FROM fact_basic JOIN dim_basic USING (k);

SELECT 'The same subqueries with the Cascades optimizer: 1 if they are estimated at thousands of groups rather than a few.';
SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';
-- The plan also has the aggregation of `count()`, which is one row: the largest aggregation is that of the subquery.
SELECT 'GROUP BY', arrayMax(arrayMap(x -> toFloat64OrZero(x), extractAll(arrayStringConcat(groupArray(explain), '\n'), 'Aggregating[^\n]*\\(rows: ~([0-9.e+]+)'))) BETWEEN 1000 AND 100000
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT k FROM t_skewed GROUP BY k) AS j JOIN d_small AS d USING (k));
SELECT 'DISTINCT', arrayMax(arrayMap(x -> toFloat64OrZero(x), extractAll(arrayStringConcat(groupArray(explain), '\n'), 'Distinct[^\n]*\\(rows: ~([0-9.e+]+)'))) BETWEEN 1000 AND 100000
FROM (EXPLAIN estimates = 1 SELECT count() FROM (SELECT DISTINCT k FROM t_skewed) AS j JOIN d_small AS d USING (k));
SET enable_cascades_optimizer = 0, make_distributed_plan = 0;

DROP TABLE t_skewed;
DROP TABLE d_small;
DROP TABLE fact_basic;
DROP TABLE dim_basic;
