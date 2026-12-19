-- The runtime filter on the tuple of all the keys of a JOIN (see `06137_join_runtime_filter_on_composite_key`)
-- with long keys. The Bloom filter on the tuple hashes a long value by its size, its first bytes and its last bytes,
-- so that a long key is not read once more for it. It does not tell apart the values that differ only in the middle,
-- and it never rejects a row that has a match. An exact set is full when its keys take more bytes than the Bloom
-- filter would, and long keys reach that in the middle of a block.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_runtime_filter_from_fixed_hash_table = 0;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET join_runtime_filter_exact_values_limit = 10, join_runtime_bloom_filter_bytes = 524288;
-- No filter is switched off for passing all the rows, so every filter checks every row.
SET join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SET enable_join_runtime_filters_index_analysis = 0;
SET allow_suspicious_fixed_string_types = 1;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;
DROP TABLE IF EXISTS dim_lc;

-- All the 50 x 50 pairs on the left side, and 50 pairs on the right side with every value of each key.
-- The values of `ends` and of `fixed` differ in their first bytes, the values of `middle` have the same size
-- and differ only in three bytes in the middle.
CREATE TABLE fact (ends String, middle String, fixed FixedString(300), k UInt32, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE TABLE dim (ends String, middle String, fixed FixedString(300), k UInt32) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO fact SELECT
    toString(number % 50) || repeat('x', 400) || toString(number % 50),
    repeat('a', 200) || leftPad(toString(number % 50), 3, '0') || repeat('b', 200),
    toFixedString(toString(number % 50) || repeat('y', 250), 300),
    intDiv(number, 50),
    number
FROM numbers(2500);

INSERT INTO dim SELECT
    toString(number) || repeat('x', 400) || toString(number),
    repeat('a', 200) || leftPad(toString(number), 3, '0') || repeat('b', 200),
    toFixedString(toString(number) || repeat('y', 250), 300),
    (number * 7 + 1) % 50
FROM numbers(50);

-- The same pairs as in `dim` in the first 50 rows of 5000.
CREATE TABLE dim_lc (n UInt32, ends LowCardinality(String), k UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO dim_lc SELECT number, toString(number) || repeat('x', 400) || toString(number), (number * 7 + 1) % 50 FROM numbers(5000);

SELECT '-- bloom filter';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.ends = d.ends AND f.k = d.k SETTINGS log_comment = '06158_bloom_ends';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.middle = d.middle AND f.k = d.k SETTINGS log_comment = '06158_bloom_middle';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.fixed = d.fixed AND f.k = d.k SETTINGS log_comment = '06158_bloom_fixed';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.ends = d.ends AND f.middle = d.middle AND f.fixed = d.fixed AND f.k = d.k;

-- An exact set compares the whole values.
SELECT '-- exact set';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.middle = d.middle AND f.k = d.k SETTINGS log_comment = '06158_exact_middle', join_runtime_filter_exact_values_limit = 10000;

-- A set may take as many bytes as the Bloom filter that replaces it, so a set of long keys gets full in the middle
-- of a block. The Bloom filter then gets the keys of the set and the rest of the block.
SELECT '-- exact set full of bytes';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.ends = d.ends AND f.k = d.k
SETTINGS log_comment = '06158_bytes_ends', join_runtime_filter_exact_values_limit = 10000, join_runtime_bloom_filter_bytes = 8192;

SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM fact AS f INNER JOIN dim AS d ON f.ends = d.ends AND f.k = d.k
    SETTINGS join_runtime_filter_exact_values_limit = 10000, join_runtime_bloom_filter_bytes = 8192)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

-- The bytes of the keys of a block do not include the dictionary of a `LowCardinality` column. Here the dictionary
-- may have all the 5000 keys of the table, while the build side has 50 of them: their set stays exact.
SELECT '-- LowCardinality keys';
SELECT count(), sum(v) FROM (SELECT toLowCardinality(ends) AS ends, k, v FROM fact) AS f
INNER JOIN (SELECT ends, k FROM dim_lc WHERE n < 50) AS d ON f.ends = d.ends AND f.k = d.k
SETTINGS join_runtime_filter_exact_values_limit = 10000;

SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', (size|set bits) [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM (SELECT toLowCardinality(ends) AS ends, k, v FROM fact) AS f
    INNER JOIN (SELECT ends, k FROM dim_lc WHERE n < 50) AS d ON f.ends = d.ends AND f.k = d.k
    SETTINGS join_runtime_filter_exact_values_limit = 10000)
WHERE explain LIKE '%BuildRuntimeFilter (%' OR explain LIKE '%Runtime filter (%';

SELECT '-- no filters';
SELECT count(), sum(v) FROM fact AS f INNER JOIN dim AS d ON f.middle = d.middle AND f.k = d.k SETTINGS enable_join_runtime_filters = 0;

SYSTEM FLUSH LOGS query_log;

-- The filters on the single keys reject nothing. The Bloom filter on the tuple rejects the rows without a match
-- (it may pass a few of them), unless the long values differ only in the middle: then it rejects nothing.
SELECT '-- rows rejected by the filters';
SELECT log_comment,
    multiIf(log_comment = '06158_bloom_middle', rejected = 0, log_comment = '06158_exact_middle', rejected = 2450, rejected BETWEEN 2400 AND 2450)
FROM
(
    SELECT log_comment, ProfileEvents['RuntimeFilterRowsChecked'] - ProfileEvents['RuntimeFilterRowsPassed'] AS rejected
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND log_comment IN ('06158_bloom_ends', '06158_bloom_middle', '06158_bloom_fixed', '06158_exact_middle', '06158_bytes_ends')
)
ORDER BY log_comment;

DROP TABLE fact;
DROP TABLE dim;
DROP TABLE dim_lc;
