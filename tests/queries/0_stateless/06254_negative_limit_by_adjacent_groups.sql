-- `NegativeLimitBySortedStreamTransform` copies the kept rows of adjacent groups as one span.

SET enable_parallel_replicas = 0, max_threads = 4, max_block_size = 3;

DROP TABLE IF EXISTS t_negative_limit_by_spans;
CREATE TABLE t_negative_limit_by_spans (a LowCardinality(String), b Nullable(Int32), d UInt64)
ENGINE = MergeTree ORDER BY (a, b, d) SETTINGS allow_nullable_key = 1, index_granularity = 64;

SYSTEM STOP MERGES t_negative_limit_by_spans;

-- Groups of one row next to each other, a group of four, a group of NULLs, and a group across blocks.
INSERT INTO t_negative_limit_by_spans VALUES ('x', 1, 1), ('x', 2, 2), ('x', 3, 3), ('x', 4, 4), ('x', 4, 5), ('x', 4, 6), ('x', 4, 7), ('x', 5, 8), ('x', NULL, 9), ('x', NULL, 10), ('y', 1, 11), ('y', 1, 12), ('y', 1, 13), ('y', 1, 14), ('y', 1, 15), ('y', 2, 16);
INSERT INTO t_negative_limit_by_spans VALUES ('x', 2, 17), ('x', 6, 18), ('z', NULL, 19);

SELECT 'plan', count() > 0 FROM (EXPLAIN PIPELINE SELECT a, b FROM t_negative_limit_by_spans ORDER BY a, b LIMIT -2 BY a, b) WHERE explain LIKE '%NegativeLimitBySortedStreamTransform%';

SELECT 'limit -1';
SELECT a, b, d FROM t_negative_limit_by_spans ORDER BY a, b, d LIMIT -1 BY a, b;
SELECT 'limit -2';
SELECT a, b, d FROM t_negative_limit_by_spans ORDER BY a, b, d LIMIT -2 BY a, b;
SELECT 'limit -2 offset -1';
SELECT a, b, d FROM t_negative_limit_by_spans ORDER BY a, b, d LIMIT -2 OFFSET -1 BY a, b;

-- More data, compared with the rows of the same groups chosen by `row_number`.
TRUNCATE TABLE t_negative_limit_by_spans;
INSERT INTO t_negative_limit_by_spans SELECT toString(number % 5), if(number % 11 = 0, NULL, toInt32(number % 7)), number FROM numbers(1000);
INSERT INTO t_negative_limit_by_spans SELECT toString(number % 3), if(number % 5 = 0, NULL, toInt32(number % 4)), number % 50 FROM numbers(1000);
INSERT INTO t_negative_limit_by_spans SELECT toString(number % 7), toInt32(number % 2), number % 3 FROM numbers(1000);

SELECT 'unique keys',
    (SELECT groupArray((a, b, d)) FROM (SELECT a, b, d FROM t_negative_limit_by_spans ORDER BY a, b, d LIMIT -1 BY a, b, d))
  = (SELECT groupArray((a, b, d)) FROM (SELECT a, b, d FROM (SELECT DISTINCT a, b, d FROM t_negative_limit_by_spans) ORDER BY a, b, d));

SELECT 'limit -2 offset -1 oracle',
    (SELECT groupArray((a, b, d)) FROM (SELECT a, b, d FROM t_negative_limit_by_spans ORDER BY a, b, d LIMIT -2 OFFSET -1 BY a, b))
  = (SELECT groupArray((a, b, d)) FROM (
        SELECT a, b, d FROM (SELECT a, b, d, row_number() OVER (PARTITION BY a, b ORDER BY d DESC) AS r FROM t_negative_limit_by_spans)
        WHERE r BETWEEN 2 AND 3 ORDER BY a, b, d));

DROP TABLE t_negative_limit_by_spans;
