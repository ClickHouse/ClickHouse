-- The runtime filter on the tuple of all the keys of a JOIN (see `06137_join_runtime_filter_on_composite_key`)
-- with `Nullable` and `LowCardinality` keys, and with a key that is a tuple itself; as an exact set and as a Bloom filter.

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

-- A NULL key never matches, and a `LowCardinality` key is compared by its values.
SELECT '-- Nullable and LowCardinality keys';
SELECT count(), sum(v) FROM (SELECT if(k1 % 10 = 0, NULL, k1) AS a, toLowCardinality(toString(k2)) AS b, v FROM fact) AS f
INNER JOIN (SELECT if(k1 % 4 = 0, NULL, k1) AS a, toLowCardinality(toString(k2)) AS b FROM dim) AS d ON f.a = d.a AND f.b = d.b;
SELECT count(), sum(v) FROM (SELECT if(k1 % 10 = 0, NULL, k1) AS a, toLowCardinality(toString(k2)) AS b, v FROM fact) AS f
INNER JOIN (SELECT if(k1 % 4 = 0, NULL, k1) AS a, toLowCardinality(toString(k2)) AS b FROM dim) AS d ON f.a = d.a AND f.b = d.b
SETTINGS join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM (SELECT if(k1 % 10 = 0, NULL, k1) AS a, toLowCardinality(toString(k2)) AS b, v FROM fact) AS f
INNER JOIN (SELECT if(k1 % 4 = 0, NULL, k1) AS a, toLowCardinality(toString(k2)) AS b FROM dim) AS d ON f.a = d.a AND f.b = d.b
SETTINGS enable_join_runtime_filters = 0;
SELECT count(), sum(v) FROM (SELECT toLowCardinality(toNullable(toString(k1))) AS a, toNullable(toFloat64(k2)) AS b, v FROM fact) AS f
INNER JOIN (SELECT toLowCardinality(toNullable(toString(k1))) AS a, if(k2 % 5 = 0, NULL, toFloat64(k2)) AS b FROM dim) AS d ON f.a = d.a AND f.b = d.b
SETTINGS join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM (SELECT toLowCardinality(toNullable(toString(k1))) AS a, toNullable(toFloat64(k2)) AS b, v FROM fact) AS f
INNER JOIN (SELECT toLowCardinality(toNullable(toString(k1))) AS a, if(k2 % 5 = 0, NULL, toFloat64(k2)) AS b FROM dim) AS d ON f.a = d.a AND f.b = d.b
SETTINGS enable_join_runtime_filters = 0;

-- A key that is a tuple itself: a NULL inside it is equal to a NULL at the same place of another tuple.
SELECT '-- tuple as a key';
SELECT count(), sum(v) FROM (SELECT tuple(if(k1 % 10 = 0, NULL, k1), k2) AS t, v FROM fact) AS f
INNER JOIN (SELECT tuple(if(k1 % 20 = 0, NULL, k1), k2) AS t FROM dim) AS d ON f.t = d.t;
SELECT count(), sum(v) FROM (SELECT tuple(if(k1 % 10 = 0, NULL, k1), k2) AS t, v FROM fact) AS f
INNER JOIN (SELECT tuple(if(k1 % 20 = 0, NULL, k1), k2) AS t FROM dim) AS d ON f.t = d.t
SETTINGS join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM (SELECT tuple(if(k1 % 10 = 0, NULL, k1), k2) AS t, v FROM fact) AS f
INNER JOIN (SELECT tuple(if(k1 % 20 = 0, NULL, k1), k2) AS t FROM dim) AS d ON f.t = d.t
SETTINGS enable_join_runtime_filters = 0;

DROP TABLE fact;
DROP TABLE dim;
