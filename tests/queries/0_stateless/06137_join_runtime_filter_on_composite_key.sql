-- A JOIN on several keys gets one more runtime filter, on the tuple of all the keys. The filters of the single keys
-- pass every combination of the key values of the right side, so they filter nothing when each key takes all its values
-- there, while only a few combinations of them exist.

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
CREATE TABLE fact (k1 UInt32, k2 UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 100;
CREATE TABLE dim (k1 UInt32, k2 UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fact SELECT number % 300, intDiv(number, 300), number FROM numbers(90000);
INSERT INTO dim SELECT number, (number * 7 + 1) % 300 FROM numbers(300);

SELECT '-- plan';
SELECT countIf(explain LIKE '%BuildRuntimeFilter%'), countIf(explain LIKE '%Build runtime join filter on key tuple%')
FROM (EXPLAIN SELECT count() FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2);
SELECT countIf(explain LIKE '%BuildRuntimeFilter%'), countIf(explain LIKE '%Build runtime join filter on key tuple%')
FROM (EXPLAIN SELECT count() FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS join_runtime_filter_on_composite_key = 0);
-- One key: nothing to combine.
SELECT countIf(explain LIKE '%BuildRuntimeFilter%'), countIf(explain LIKE '%Build runtime join filter on key tuple%')
FROM (EXPLAIN SELECT count() FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1);

SELECT '-- exact set';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06137_exact_on';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06137_exact_off', join_runtime_filter_on_composite_key = 0;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS enable_join_runtime_filters = 0;

SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

SELECT '-- bloom filter';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06137_bloom_on', join_runtime_filter_exact_values_limit = 10;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS log_comment = '06137_bloom_off', join_runtime_filter_exact_values_limit = 10, join_runtime_filter_on_composite_key = 0;

SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS join_runtime_filter_exact_values_limit = 10)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

-- The partial filters of two build streams are merged.
SELECT '-- merged partial filters';
SELECT count(), sum(v) FROM fact AS f
INNER JOIN (SELECT k1, k2 FROM dim WHERE k1 < 150 UNION ALL SELECT k1, k2 FROM dim WHERE k1 >= 150) AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS max_threads = 2;
SELECT count(), sum(v) FROM fact AS f
INNER JOIN (SELECT k1, k2 FROM dim WHERE k1 < 150 UNION ALL SELECT k1, k2 FROM dim WHERE k1 >= 150) AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS max_threads = 2, join_runtime_filter_exact_values_limit = 10;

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

-- The tuples of the right side are checked against the primary key (k1, k2): of the three granules of every `k1`, one
-- has the `k2` of the right side. The filters of the single keys keep every granule.
SELECT '-- index analysis';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS log_comment = '06137_index_on', enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1;
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS log_comment = '06137_index_off', enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1, join_runtime_filter_on_composite_key = 0;

-- `Nullable` columns in the primary key. A NULL key of the `AND` form matches nothing, while a NULL inside a tuple key
-- is equal to a NULL at the same place: in both cases the granules are pruned by the tuples with their NULL elements.
SELECT '-- index analysis, Nullable primary key';
DROP TABLE IF EXISTS fact_nullable;
DROP TABLE IF EXISTS dim_nullable;
CREATE TABLE fact_nullable (k1 Nullable(UInt32), k2 Nullable(UInt32), v UInt64) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 100, allow_nullable_key = 1;
CREATE TABLE dim_nullable (k1 Nullable(UInt32), k2 Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fact_nullable SELECT if(number % 300 % 10 = 0, NULL, number % 300), if(intDiv(number, 300) % 7 = 0, NULL, intDiv(number, 300)), number FROM numbers(90000);
INSERT INTO dim_nullable SELECT if(number % 4 = 0, NULL, number), if(number % 9 = 0, NULL, (number * 7 + 1) % 300) FROM numbers(300);
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS log_comment = '06137_index_nullable_and', enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1;
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS enable_join_runtime_filters = 0;
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON (f.k1, f.k2) = (d.k1, d.k2)
SETTINGS log_comment = '06137_index_nullable_tuple', enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1;
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON (f.k1, f.k2) = (d.k1, d.k2) SETTINGS enable_join_runtime_filters = 0;

SYSTEM FLUSH LOGS query_log;

-- The filter on the tuple rejects all the rows without a match, the filters of the single keys reject nothing.
SELECT '-- rows rejected by the filters';
SELECT log_comment, ProfileEvents['RuntimeFilterRowsChecked'] - ProfileEvents['RuntimeFilterRowsPassed']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment IN ('06137_exact_on', '06137_exact_off', '06137_bloom_off')
ORDER BY log_comment;
-- A Bloom filter may pass a row without a match.
SELECT log_comment, ProfileEvents['RuntimeFilterRowsChecked'] - ProfileEvents['RuntimeFilterRowsPassed'] BETWEEN 89000 AND 89700
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06137_bloom_on';

SELECT '-- granules dropped';
SELECT log_comment, ProfileEvents['RuntimeFilterGranulesDropped'] > 500
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06137_index_on', '06137_index_off', '06137_index_nullable_and', '06137_index_nullable_tuple')
ORDER BY log_comment;

DROP TABLE fact;
DROP TABLE dim;
DROP TABLE fact_nullable;
DROP TABLE dim_nullable;
