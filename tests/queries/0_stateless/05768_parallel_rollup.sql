-- `WITH ROLLUP` merges a level with many rows on `max_threads` threads, split by the hash of the level's keys.
-- With `max_threads = 1` every level is merged on one thread, so the results must be the same.

DROP TABLE IF EXISTS t_parallel_rollup;
CREATE TABLE t_parallel_rollup (a UInt32, b Nullable(String), c LowCardinality(String), d UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
-- 120000 distinct (a, b, c, d): more rows in the first level than the parallel merge needs (100000).
INSERT INTO t_parallel_rollup SELECT number % 13, if(number % 17 = 0, NULL, toString(number % 101)), toString(number % 7), number % 60000, number FROM numbers(120000);

SET max_block_size = 10000;

-- Rows and a hash of each level.
SELECT 'rollup';
SELECT g, count(), sum(cityHash64(toString((a, b, c, d, s, n)))) FROM
(
    SELECT a, b, c, d, sum(v) AS s, count() AS n, GROUPING(a, b, c, d) AS g FROM t_parallel_rollup GROUP BY a, b, c, d WITH ROLLUP
) GROUP BY g ORDER BY g SETTINGS max_threads = 1;
SELECT g, count(), sum(cityHash64(toString((a, b, c, d, s, n)))) FROM
(
    SELECT a, b, c, d, sum(v) AS s, count() AS n, GROUPING(a, b, c, d) AS g FROM t_parallel_rollup GROUP BY a, b, c, d WITH ROLLUP
) GROUP BY g ORDER BY g SETTINGS max_threads = 8;

-- `group_by_use_nulls` merges the levels with the aggregator of the intermediate header.
SELECT 'group_by_use_nulls';
SELECT count(), sum(cityHash64(toString((a, b, c, d, s)))) FROM
(
    SELECT a, b, c, d, sum(v) AS s FROM t_parallel_rollup GROUP BY ROLLUP(a, b, c, d)
) SETTINGS max_threads = 1, group_by_use_nulls = 1;
SELECT count(), sum(cityHash64(toString((a, b, c, d, s)))) FROM
(
    SELECT a, b, c, d, sum(v) AS s FROM t_parallel_rollup GROUP BY ROLLUP(a, b, c, d)
) SETTINGS max_threads = 8, group_by_use_nulls = 1;

DROP TABLE t_parallel_rollup;

-- `-0.` and `0.` are the same key, so they must land in the same part. Aggregation in order keeps both in its output,
-- here one chunk of 120000 rows.
DROP TABLE IF EXISTS t_parallel_rollup_negative_zero;
CREATE TABLE t_parallel_rollup_negative_zero (k Float64, id UInt64) ENGINE = MergeTree ORDER BY (k, id);
INSERT INTO t_parallel_rollup_negative_zero SELECT if(number % 2, -0., 0.), number FROM numbers(120000);

SELECT 'negative zero';
SELECT g, k, n FROM
(
    SELECT k, id, count() AS n, GROUPING(k, id) AS g FROM t_parallel_rollup_negative_zero GROUP BY k, id WITH ROLLUP
) WHERE g != 0 ORDER BY g, n
SETTINGS max_threads = 1, optimize_aggregation_in_order = 1, max_block_size = 200000, aggregation_in_order_max_block_bytes = 1000000000;
SELECT g, k, n FROM
(
    SELECT k, id, count() AS n, GROUPING(k, id) AS g FROM t_parallel_rollup_negative_zero GROUP BY k, id WITH ROLLUP
) WHERE g != 0 ORDER BY g, n
SETTINGS max_threads = 8, optimize_aggregation_in_order = 1, max_block_size = 200000, aggregation_in_order_max_block_bytes = 1000000000;

SELECT 'negative zero, group_by_use_nulls';
SELECT k, n FROM
(
    SELECT k, id, count() AS n FROM t_parallel_rollup_negative_zero GROUP BY ROLLUP(k, id)
) WHERE id IS NULL ORDER BY k NULLS LAST, n
SETTINGS max_threads = 1, group_by_use_nulls = 1, optimize_aggregation_in_order = 1, max_block_size = 200000, aggregation_in_order_max_block_bytes = 1000000000;
SELECT k, n FROM
(
    SELECT k, id, count() AS n FROM t_parallel_rollup_negative_zero GROUP BY ROLLUP(k, id)
) WHERE id IS NULL ORDER BY k NULLS LAST, n
SETTINGS max_threads = 8, group_by_use_nulls = 1, optimize_aggregation_in_order = 1, max_block_size = 200000, aggregation_in_order_max_block_bytes = 1000000000;

DROP TABLE t_parallel_rollup_negative_zero;
