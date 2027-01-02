-- The number of distinct values estimated from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- can be far below the actual one, so the key that it is joined with decides the estimate: with its distinct count if
-- that one is measured, and with its rows otherwise. A count is not measured if the statistics cover a part of the
-- rows, or if it was taken from a column whose count is a guess: the other key of an earlier join, or the same column
-- of another input of `INTERSECT`. Such a join is estimated as without the estimate from the compressed size.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim_partial;
DROP TABLE IF EXISTS dim_measured;
DROP TABLE IF EXISTS dim_guessed;
DROP TABLE IF EXISTS dim_repeated;

-- One key in a million rows: about one distinct value by the compressed size. The `basic` statistics give the
-- estimator a guess of the distinct count of `k`, a tenth of the rows, without the estimate from the compressed size.
CREATE TABLE fact (id UInt32, k UInt32 CODEC(LZ4) STATISTICS(basic))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO fact SELECT number, 1 FROM numbers(1000000);

-- A unique key whose statistics cover one row of 100001: the part of 100000 rows was written before the statistics.
CREATE TABLE dim_partial (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
SYSTEM STOP MERGES dim_partial;
INSERT INTO dim_partial SELECT number FROM numbers(100000);
ALTER TABLE dim_partial ADD STATISTICS k TYPE uniq;
INSERT INTO dim_partial VALUES (100000);

-- A unique key with a measured distinct count, and a unique key with a guess of it: a tenth of the rows.
CREATE TABLE dim_measured (k UInt32 STATISTICS(uniq)) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO dim_measured SELECT number FROM numbers(100000);
CREATE TABLE dim_guessed (k UInt32 STATISTICS(basic)) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO dim_guessed SELECT number FROM numbers(100000);

-- 100 keys of 1000 rows each, with a measured distinct count.
CREATE TABLE dim_repeated (id UInt32, k UInt32 STATISTICS(uniq)) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO dim_repeated SELECT number, number % 100 FROM numbers(100000);

-- The estimated rows of the join of each query, with the estimate from the compressed size and without it.
-- For the regular optimizer, with the selectivity that `EXPLAIN` reports for the join as well.
CREATE TEMPORARY TABLE join_rows (query String, optimizer String, with_estimate UInt8, estimate String);

INSERT INTO join_rows SELECT '1. statistics of a part of the rows', 'regular', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)') || ', selectivity ' || extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN dim_partial USING (k));
INSERT INTO join_rows SELECT '1. statistics of a part of the rows', 'regular', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)') || ', selectivity ' || extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN dim_partial USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT '2. count lowered to a guess by a join', 'regular', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)') || ', selectivity ' || extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM dim_measured JOIN dim_guessed ON dim_measured.k = dim_guessed.k JOIN fact ON fact.k = dim_measured.k);
INSERT INTO join_rows SELECT '2. count lowered to a guess by a join', 'regular', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)') || ', selectivity ' || extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM dim_measured JOIN dim_guessed ON dim_measured.k = dim_guessed.k JOIN fact ON fact.k = dim_measured.k)
SETTINGS estimate_distinct_values_from_metadata = 0;

-- All rows of `fact` have the key 1, which 1000 rows of `dim_repeated` have: the join has a billion rows. The measured
-- count of 100 keys tells that, and the estimate from the compressed size lets it: the guess for `k` of `fact` hides it.
INSERT INTO join_rows SELECT '4. measured count', 'regular', 1, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)') || ', selectivity ' || extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN dim_repeated USING (k));
INSERT INTO join_rows SELECT '4. measured count', 'regular', 0, extract(arrayStringConcat(groupArray(explain), '\n'), 'Output rows: estimated ([^\n]+)') || ', selectivity ' || extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM fact JOIN dim_repeated USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 4, explain_query_plan_default = 'legacy';

INSERT INTO join_rows SELECT '1. statistics of a part of the rows', 'Cascades', 1, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM fact JOIN dim_partial USING (k));
INSERT INTO join_rows SELECT '1. statistics of a part of the rows', 'Cascades', 0, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM fact JOIN dim_partial USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

-- The join of the two dimension tables lowers the measured count of 100000 keys to the guess of 10000.
INSERT INTO join_rows SELECT '2. count lowered to a guess by a join', 'Cascades', 1, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM dim_measured JOIN dim_guessed ON dim_measured.k = dim_guessed.k JOIN fact ON fact.k = dim_measured.k);
INSERT INTO join_rows SELECT '2. count lowered to a guess by a join', 'Cascades', 0, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM dim_measured JOIN dim_guessed ON dim_measured.k = dim_guessed.k JOIN fact ON fact.k = dim_measured.k)
SETTINGS estimate_distinct_values_from_metadata = 0;

-- So does `INTERSECT`.
INSERT INTO join_rows SELECT '3. count lowered to a guess by INTERSECT', 'Cascades', 1, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM fact JOIN (SELECT k FROM dim_measured INTERSECT SELECT k FROM dim_guessed) AS d USING (k));
INSERT INTO join_rows SELECT '3. count lowered to a guess by INTERSECT', 'Cascades', 0, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM fact JOIN (SELECT k FROM dim_measured INTERSECT SELECT k FROM dim_guessed) AS d USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

INSERT INTO join_rows SELECT '4. measured count', 'Cascades', 1, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM fact JOIN dim_repeated USING (k));
INSERT INTO join_rows SELECT '4. measured count', 'Cascades', 0, formatReadableQuantity(toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'JoinLogical[^\n]*\\(rows: ~([0-9.e+]+)')))
FROM (EXPLAIN estimates = 1 SELECT count() FROM fact JOIN dim_repeated USING (k))
SETTINGS estimate_distinct_values_from_metadata = 0;

SET enable_cascades_optimizer = 0, make_distributed_plan = 0;

SELECT 'The estimated rows of the join with the estimate from the compressed size, and without it.';
SELECT query, optimizer, anyIf(estimate, with_estimate = 1), anyIf(estimate, with_estimate = 0) FROM join_rows GROUP BY query, optimizer ORDER BY query, optimizer;

DROP TABLE fact;
DROP TABLE dim_partial;
DROP TABLE dim_measured;
DROP TABLE dim_guessed;
DROP TABLE dim_repeated;
