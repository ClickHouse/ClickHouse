-- The runtime filter on the tuple of all the keys of a JOIN (see `06137_join_runtime_filter_on_composite_key`)
-- with the other kinds of JOIN, with a condition that is not a key, and with three keys of different types.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_runtime_filter_from_fixed_hash_table = 0;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET join_runtime_filter_exact_values_limit = 10000, join_runtime_bloom_filter_bytes = 524288;
-- No filter is switched off for passing all the rows, so every filter checks every row.
SET join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SET enable_join_runtime_filters_index_analysis = 0;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;

-- All the 300 x 300 pairs on the left side, and 300 pairs on the right side with every value of each key.
-- The granularity does not matter here; it is pinned because a JOIN takes several times longer with small granules.
CREATE TABLE fact (k1 UInt32, k2 UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 8192;
CREATE TABLE dim (k1 UInt32, k2 UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fact SELECT number % 300, intDiv(number, 300), number FROM numbers(90000);
INSERT INTO dim SELECT number, (number * 7 + 1) % 300 FROM numbers(300);

SELECT '-- kinds of join';
SELECT count(), sum(v) FROM fact AS f LEFT SEMI JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2;
SELECT count(), sum(v) FROM fact AS f RIGHT JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2;
SELECT count(), sum(v) FROM fact AS f LEFT ANTI JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2;
-- The condition on both sides is not a key of the filter.
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 AND f.v + d.k1 > 45000;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 AND f.v + d.k1 > 45000 SETTINGS enable_join_runtime_filters = 0;

SELECT '-- three keys, with casts to the common types';
SELECT count(), sum(v) FROM fact AS f
INNER JOIN (SELECT toInt64(k1) AS a, toUInt16(k2) AS b, toString(k1 % 3) AS c FROM dim) AS d ON f.k1 = d.a AND f.k2 = d.b AND toString(f.v % 3) = d.c;
SELECT count(), sum(v) FROM fact AS f
INNER JOIN (SELECT toInt64(k1) AS a, toUInt16(k2) AS b, toString(k1 % 3) AS c FROM dim) AS d ON f.k1 = d.a AND f.k2 = d.b AND toString(f.v % 3) = d.c
SETTINGS join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM fact AS f
INNER JOIN (SELECT toInt64(k1) AS a, toUInt16(k2) AS b, toString(k1 % 3) AS c FROM dim) AS d ON f.k1 = d.a AND f.k2 = d.b AND toString(f.v % 3) = d.c
SETTINGS enable_join_runtime_filters = 0;

DROP TABLE fact;
DROP TABLE dim;
