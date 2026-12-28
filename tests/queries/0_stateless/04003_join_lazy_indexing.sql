-- Test lazy columns indexing in joins with small limit

SET query_plan_min_columns_for_join_lazy_indexing = 1;
SET query_plan_optimize_join_order_limit = 1;
SET query_plan_join_swap_table = false;
SET join_algorithm = 'hash';

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS t3;

CREATE TABLE t1 (a UInt64, b UInt64, c String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t2 (a UInt64, b UInt64, c String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t3 (a UInt64, c String) ENGINE = MergeTree ORDER BY a;

INSERT INTO t1 SELECT number, number, toString(number) FROM numbers(10000);
INSERT INTO t2 SELECT number, 50, toString(number) FROM numbers(100);
INSERT INTO t3 SELECT number, toString(number) FROM numbers(100);

-- Join followed by LIMIT
SELECT count(*) FROM (
    SELECT * FROM t1 JOIN t2 ON t1.a = t2.a LIMIT 5
);

-- Join followed by filter and LIMIT
SELECT count(*) FROM (
    SELECT * FROM t1 JOIN t2 ON t1.a = t2.a WHERE t1.b < t2.b LIMIT 5
);

-- Join followed by ORDER BY + LIMIT
SELECT count(*) FROM (
    SELECT * FROM t1 JOIN t2 ON t1.a = t2.a ORDER BY t1.a LIMIT 5
);

-- Two joins
SELECT count(*) FROM (
    SELECT * FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t1.a == t3.a
);

-- Filter between joins
SELECT count(*) FROM (
    SELECT * FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t1.a == t3.a WHERE t1.b < t2.b
);

-- Two joins followed by LIMIT
SELECT count(*) FROM (
    SELECT * FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t1.a == t3.a LIMIT 5
);

-- LIMIT between joins
SELECT count() FROM (
    SELECT *
    FROM (
        SELECT * FROM t1 JOIN t2 ON t1.a = t2.a LIMIT 5
    ) sub
    JOIN t3 ON sub.a = t3.a
);

-- Join with constant columns
SELECT *
FROM (SELECT 1 AS a, 2 AS b, 3 AS c) AS t1
JOIN (SELECT 4 AS c, 5 AS b, 1 AS a) AS t2
ON t2.a = t1.a AND ( t1.b > 0 OR t2.b > 0 )
LIMIT 1;

-- A replicating join over lazily indexed columns splits its output by the size of the rows, like without lazy indexing
SELECT
    round(sum(1 / blockSize())) <= 16,
    count(),
    sum(length(p.s) + p.a + p.b + f.v)
FROM (SELECT number AS k1, number % 100 AS k2, leftPad(toString(number), 50, 'x') AS s, toInt64(number) AS a, toInt64(number * 2) AS b FROM numbers(262144)) AS p
INNER JOIN (SELECT number * 20 AS id FROM numbers(13108)) AS r ON p.k1 = r.id
INNER JOIN (SELECT number % 100 AS id, toInt64(number) AS v FROM numbers(2000)) AS f ON p.k2 = f.id
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 3, enable_lazy_columns_replication = 1, max_threads = 1, max_block_size = 65536,
    max_joined_block_size_rows = 65536, max_joined_block_size_bytes = 4194304, min_joined_block_size_rows = 65536, min_joined_block_size_bytes = 524288,
    join_algorithm = 'hash', enable_join_runtime_filters = 0, query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0, joined_block_split_single_row = 0;

-- The split of a replicating join over lazily indexed columns follows the size of the rows the indexes keep
SELECT
    max(blockSize()) <= 40,
    count(),
    sum(length(p.s) + p.a + p.b + f.v)
FROM (SELECT number AS k1, number % 2 AS k2, repeat('x', if(number % 655 = 0, 50000, 0)) AS s, toInt64(number) AS a, toInt64(number * 2) AS b FROM numbers(65536)) AS p
INNER JOIN (SELECT number * 655 AS id FROM numbers(101)) AS r ON p.k1 = r.id
INNER JOIN (SELECT number % 2 AS id, toInt64(number) AS v FROM numbers(4)) AS f ON p.k2 = f.id
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 3, enable_lazy_columns_replication = 1, max_threads = 1, max_block_size = 65536,
    max_joined_block_size_rows = 65536, max_joined_block_size_bytes = 1048576, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    join_algorithm = 'hash', enable_join_runtime_filters = 0, query_plan_join_swap_table = 'false', query_plan_optimize_join_order_limit = 0, joined_block_split_single_row = 0;

DROP TABLE t1;
DROP TABLE t2;
DROP TABLE t3;

-- A function over a lazily indexed column must not copy its rows into more memory than the eager join would.
DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_keys;
DROP TABLE IF EXISTS t_all;
CREATE TABLE t_wide (k UInt32, a UInt32, s String) ENGINE = Memory;
CREATE TABLE t_keys (k UInt32) ENGINE = Memory;
CREATE TABLE t_all (a UInt32) ENGINE = Memory;
INSERT INTO t_wide SELECT number, number, if(number % 2 = 0, concat(repeat('0', 69999), toString(number % 10)), '1') FROM numbers(2000)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0, max_insert_block_size = 1000000;
INSERT INTO t_keys SELECT number * 2 FROM numbers(1000);
INSERT INTO t_all SELECT number FROM numbers(2000);
SELECT count(), sum(h) FROM (SELECT w.a AS a, toUInt32(w.s) AS h FROM t_wide AS w INNER JOIN t_keys AS kk ON w.k = kk.k) AS t
INNER JOIN t_all AS al ON t.a = al.a
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 0, max_threads = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, enable_join_runtime_filters = 0, max_memory_usage = 150000000;
SELECT count(), sum(h) FROM (SELECT w.a AS a, toUInt32(w.s) AS h FROM t_wide AS w INNER JOIN t_keys AS kk ON w.k = kk.k) AS t
INNER JOIN t_all AS al ON t.a = al.a
SETTINGS query_plan_min_columns_for_join_lazy_indexing = 1, max_threads = 1, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, enable_join_runtime_filters = 0, max_memory_usage = 150000000;
DROP TABLE t_wide;
DROP TABLE t_keys;
DROP TABLE t_all;
