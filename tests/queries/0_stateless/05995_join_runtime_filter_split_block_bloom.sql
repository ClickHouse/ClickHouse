-- Each of the two build streams of a join turns its partial runtime filter into a split block bloom filter, and the
-- partials are merged. A probe key of either half must pass, for every width of key the filter hashes.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 1; -- every partial turns into a bloom filter
SET join_runtime_filter_from_fixed_hash_table = 0; -- keep the merged bloom filter as the runtime filter
SET enable_join_runtime_filters_index_analysis = 0;
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 1;
SET query_plan_join_swap_table = 0;
-- The join order optimization gives the join its row estimates.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET max_threads = 2;
-- Splitting the ranges of a part would add build streams.
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS halves;

CREATE TABLE fact (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO fact SELECT number FROM numbers(60000);

-- Each half of the key set is a part of its own, read by its own build stream. The table has a row estimate, so the
-- build streams keep their filter rather than leave it to the join.
CREATE TABLE halves (k UInt64) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES halves;
INSERT INTO halves SELECT number * 2 FROM numbers(50);
INSERT INTO halves SELECT number * 2 + 100 FROM numbers(50);

-- The indentation of the line depends on the plan above it, which varies with the randomized settings, so it is trimmed.
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE
    SELECT count() FROM fact
    INNER JOIN halves AS dim
    ON fact.k = dim.k)
WHERE explain LIKE '%BuildRuntimeFilterTransform%';

-- The size shows the layout: a split block filter rounds 1000 bytes down to whole 32-byte blocks.
SELECT '-- layout';
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE
    SELECT count() FROM fact
    INNER JOIN halves AS dim
    ON fact.k = dim.k
    SETTINGS join_runtime_bloom_filter_bytes = 1000, join_runtime_filter_size_from_hash_table_stats = 0)
WHERE explain LIKE '%Runtime filter (%';

SELECT '-- UInt64';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN halves AS dim
ON fact.k = dim.k
SETTINGS log_comment = '05995_uint64';

SELECT '-- UInt32';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toUInt32(k) AS k FROM halves) AS dim
ON toUInt32(fact.k) = dim.k;

SELECT '-- Date';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toDate(k) AS k FROM halves) AS dim
ON toDate(fact.k) = dim.k;

SELECT '-- UUID';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(k), 12, '0'))) AS k FROM halves) AS dim
ON toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(fact.k), 12, '0'))) = dim.k;

SELECT '-- String';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toString(k) AS k FROM halves) AS dim
ON toString(fact.k) = dim.k
SETTINGS log_comment = '05995_string';

SELECT '-- FixedString(3)';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT CAST(char(k, 0, 0) AS FixedString(3)) AS k FROM halves) AS dim
ON CAST(char(fact.k % 256, intDiv(fact.k, 256) % 256, intDiv(fact.k, 65536)) AS FixedString(3)) = dim.k;

SELECT '-- LowCardinality(String)';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toLowCardinality(toString(k)) AS k FROM halves) AS dim
ON toLowCardinality(toString(fact.k)) = dim.k;

-- The filter drops the probe rows of absent keys: 100 of the 60000 rows match.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['RuntimeFilterRowsChecked'] > 0, ProfileEvents['RuntimeFilterRowsPassed'] < ProfileEvents['RuntimeFilterRowsChecked'] / 10
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05995_uint64', '05995_string')
ORDER BY log_comment;

DROP TABLE fact;
DROP TABLE halves;
