-- Each of the two build streams of a join turns its partial runtime filter into a split block bloom filter, and the
-- partials are merged. A probe key of either half must pass, for every width of key the filter hashes.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 1; -- every partial turns into a bloom filter
SET join_runtime_filter_from_fixed_hash_table = 0; -- keep the merged bloom filter as the runtime filter
SET join_runtime_bloom_filter_lazy = 0; -- the build streams build the bloom filter, not the hash table
SET enable_join_runtime_filters_index_analysis = 0;
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 1;
SET query_plan_join_swap_table = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET max_threads = 2;

DROP TABLE IF EXISTS fact;

CREATE TABLE fact (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO fact SELECT number FROM numbers(60000);

-- The build side is a union of two halves of the key set, read by two streams. The indentation of the line depends
-- on the plan above it, which varies with the randomized settings, so it is trimmed.
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE
    SELECT count() FROM fact
    INNER JOIN (SELECT number * 2 AS k FROM numbers(50) UNION ALL SELECT number * 2 + 100 AS k FROM numbers(50)) AS dim
    ON fact.k = dim.k)
WHERE explain LIKE '%BuildRuntimeFilterTransform%';

-- The size shows the layout: a split block filter rounds 1000 bytes down to whole 32-byte blocks.
SELECT '-- layout';
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE
    SELECT count() FROM fact
    INNER JOIN (SELECT number * 2 AS k FROM numbers(50) UNION ALL SELECT number * 2 + 100 AS k FROM numbers(50)) AS dim
    ON fact.k = dim.k
    SETTINGS join_runtime_bloom_filter_bytes = 1000, join_runtime_filter_size_from_hash_table_stats = 0)
WHERE explain LIKE '%Runtime filter (%';

SELECT '-- UInt64';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT number * 2 AS k FROM numbers(50) UNION ALL SELECT number * 2 + 100 AS k FROM numbers(50)) AS dim
ON fact.k = dim.k
SETTINGS log_comment = '05995_uint64';

SELECT '-- UInt32';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toUInt32(number * 2) AS k FROM numbers(50) UNION ALL SELECT toUInt32(number * 2 + 100) AS k FROM numbers(50)) AS dim
ON toUInt32(fact.k) = dim.k;

SELECT '-- Date';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toDate(number * 2) AS k FROM numbers(50) UNION ALL SELECT toDate(number * 2 + 100) AS k FROM numbers(50)) AS dim
ON toDate(fact.k) = dim.k;

SELECT '-- UUID';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (
    SELECT toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(number * 2), 12, '0'))) AS k FROM numbers(50)
    UNION ALL
    SELECT toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(number * 2 + 100), 12, '0'))) AS k FROM numbers(50)) AS dim
ON toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(fact.k), 12, '0'))) = dim.k;

SELECT '-- String';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (SELECT toString(number * 2) AS k FROM numbers(50) UNION ALL SELECT toString(number * 2 + 100) AS k FROM numbers(50)) AS dim
ON toString(fact.k) = dim.k
SETTINGS log_comment = '05995_string';

SELECT '-- FixedString(3)';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (
    SELECT CAST(char(number * 2, 0, 0) AS FixedString(3)) AS k FROM numbers(50)
    UNION ALL
    SELECT CAST(char(number * 2 + 100, 0, 0) AS FixedString(3)) AS k FROM numbers(50)) AS dim
ON CAST(char(fact.k % 256, intDiv(fact.k, 256) % 256, intDiv(fact.k, 65536)) AS FixedString(3)) = dim.k;

SELECT '-- LowCardinality(String)';
SELECT count(), countIf(fact.k < 100), countIf(fact.k >= 100) FROM fact
INNER JOIN (
    SELECT toLowCardinality(toString(number * 2)) AS k FROM numbers(50)
    UNION ALL
    SELECT toLowCardinality(toString(number * 2 + 100)) AS k FROM numbers(50)) AS dim
ON toLowCardinality(toString(fact.k)) = dim.k;

-- The filter drops the probe rows of absent keys: 100 of the 60000 rows match.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['RuntimeFilterRowsChecked'] > 0, ProfileEvents['RuntimeFilterRowsPassed'] < ProfileEvents['RuntimeFilterRowsChecked'] / 10
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05995_uint64', '05995_string')
ORDER BY log_comment;

DROP TABLE fact;
