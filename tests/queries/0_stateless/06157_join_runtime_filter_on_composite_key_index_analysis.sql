-- The runtime filter on the tuple of all the keys of a JOIN (see `06137_join_runtime_filter_on_composite_key`)
-- prunes granules by the primary key of the left side: while it is an exact set, it is `(k1, k2) IN (tuples)`.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_runtime_filter_from_fixed_hash_table = 0;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET join_runtime_filter_exact_values_limit = 10000, join_runtime_bloom_filter_bytes = 524288;
-- No filter is switched off for passing all the rows, so every filter checks every row.
SET join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SET enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;

-- All the 300 x 300 pairs on the left side, and 300 pairs on the right side with every value of each key.
CREATE TABLE fact (k1 UInt32, k2 UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 100;
CREATE TABLE dim (k1 UInt32, k2 UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fact SELECT number % 300, intDiv(number, 300), number FROM numbers(90000);
INSERT INTO dim SELECT number, (number * 7 + 1) % 300 FROM numbers(300);

-- The tuples of the right side are checked against the primary key (k1, k2): of the three granules of every `k1`, one
-- has the `k2` of the right side. The filters of the single keys keep every granule.
SELECT '-- index analysis';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS log_comment = 'index_on';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.k1 = d.k1 AND f.k2 = d.k2
SETTINGS log_comment = 'index_off', join_runtime_filter_on_composite_key = 0;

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
SETTINGS log_comment = 'index_nullable_and';
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON f.k1 = d.k1 AND f.k2 = d.k2 SETTINGS enable_join_runtime_filters = 0;
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON (f.k1, f.k2) = (d.k1, d.k2)
SETTINGS log_comment = 'index_nullable_tuple';
SELECT count(), sum(v) FROM fact_nullable AS f INNER JOIN dim_nullable AS d ON (f.k1, f.k2) = (d.k1, d.k2) SETTINGS enable_join_runtime_filters = 0;

SYSTEM FLUSH LOGS query_log;

SELECT '-- granules dropped';
SELECT log_comment, ProfileEvents['RuntimeFilterGranulesDropped'] > 500
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('index_on', 'index_off', 'index_nullable_and', 'index_nullable_tuple')
ORDER BY log_comment;

DROP TABLE fact;
DROP TABLE dim;
DROP TABLE fact_nullable;
DROP TABLE dim_nullable;
