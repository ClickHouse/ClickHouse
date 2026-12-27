-- A JOIN on several keys gets one more runtime filter, on the tuple of all the keys. The filters of the single keys
-- pass every combination of the key values of the right side, so they filter nothing when each key takes all its values
-- there, while only a few combinations of them exist.
--
-- The other kinds of JOIN and the types of the keys are in `06155_join_runtime_filter_on_composite_key_join_kinds`
-- and `06156_join_runtime_filter_on_composite_key_key_types`, the pruning of granules is in
-- `06157_join_runtime_filter_on_composite_key_index_analysis`.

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
-- In the `auto` mode, the hash table statistics of an earlier run can leave the per-key bloom filters to the join.
SET join_runtime_bloom_filter_built_by_join = 'off';

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;

-- All the 300 x 300 pairs on the left side, and 300 pairs on the right side with every value of each key.
-- The granularity does not matter here; it is pinned because a JOIN takes several times longer with small granules.
CREATE TABLE fact (k1 UInt32, k2 UInt32, v UInt64) ENGINE = MergeTree ORDER BY (k1, k2) SETTINGS index_granularity = 8192;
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

DROP TABLE fact;
DROP TABLE dim;
