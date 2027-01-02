SET enable_analyzer = 1, enable_parallel_replicas = 0, optimize_syntax_fuse_functions = 0, max_threads = 2,
    enable_adaptive_aggregator = 0, optimize_uniq_exact_radix_partitioning = 1, max_untracked_memory = 0,
    collect_hash_table_stats_during_aggregation = 1, max_bytes_ratio_before_external_group_by = 0,
    max_bytes_before_external_group_by = 0, max_block_size = 65536,
    max_rows_to_group_by = 0, max_rows_to_read = 0;

-- Each value occurs in every group. The second copy of a pair can arrive on a different stream.
DROP TABLE IF EXISTS grouped_pairs;
CREATE TABLE grouped_pairs (g Int32, v Int64, wide UInt64, narrow UInt32) ENGINE = Memory;
INSERT INTO grouped_pairs SELECT
    toInt32(number % 32) - 16, toInt64(intDiv(number, 32) % 32768) - 16384,
    9223372036854775808 + number % 512, 4294967295 - intDiv(number, 512)
FROM numbers(2097152);

-- The first execution measures the number of groups and the size of the sets.
SELECT g, sum(v) AS s, uniqExact(v) AS u, count() AS c, avg(v) AS a FROM grouped_pairs GROUP BY g FORMAT Null;
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT g, sum(v) AS s, uniqExact(v) AS u, count() AS c, avg(v) AS a FROM grouped_pairs GROUP BY g)
WHERE explain LIKE '%RadixUniqExactBuildTransform%';

-- The other aggregates must still see all rows.
SELECT count(), min(g), max(g), min(u), max(u), sum(c), sum(s), min(a), max(a)
FROM (SELECT g, sum(v) AS s, uniqExact(v) AS u, count() AS c, avg(v) AS a FROM grouped_pairs GROUP BY g);

-- Reverse the widths, set the high bits and produce multiple output chunks after spilling.
SET max_block_size = 256;
SELECT wide, uniqExact(narrow) AS u FROM grouped_pairs GROUP BY wide FORMAT Null;
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT wide, uniqExact(narrow) AS u FROM grouped_pairs GROUP BY wide)
WHERE explain LIKE '%RadixUniqExactBuildTransform%' SETTINGS max_bytes_before_external_group_by = '4Mi';
SELECT count(), min(wide), max(wide), min(u), max(u) FROM (SELECT wide, uniqExact(narrow) AS u FROM grouped_pairs GROUP BY wide)
SETTINGS max_bytes_before_external_group_by = '4Mi';

-- Small sets stay on the ordinary path, even with the same number of groups.
SELECT g, uniqExact(v % 8) FROM grouped_pairs GROUP BY g FORMAT Null;
SELECT count() FROM (EXPLAIN PIPELINE SELECT g, uniqExact(v % 8) FROM grouped_pairs GROUP BY g)
WHERE explain LIKE '%RadixUniqExactBuildTransform%';

-- A stale hint must not introduce a group for an empty input.
TRUNCATE TABLE grouped_pairs;
SELECT count(), sum(u) FROM (SELECT wide, uniqExact(narrow) AS u FROM grouped_pairs GROUP BY wide);

-- Reconsider the plan when the sets shrink.
INSERT INTO grouped_pairs VALUES (1, 2, 3, 4);
SELECT wide, uniqExact(narrow) AS u FROM grouped_pairs GROUP BY wide;
SELECT count() FROM (EXPLAIN PIPELINE SELECT wide, uniqExact(narrow) AS u FROM grouped_pairs GROUP BY wide)
WHERE explain LIKE '%RadixUniqExactBuildTransform%';
DROP TABLE grouped_pairs;
