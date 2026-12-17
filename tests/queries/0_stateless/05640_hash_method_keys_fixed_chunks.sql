-- Random settings limits: index_granularity=(1024, None); index_granularity_bytes=(100000, None)
-- GROUP BY, DISTINCT, IN and JOIN over the fixed-width key sets that are batch-packed in clause order: sets with a key
-- of another width than 1, 2, 4, 8 or 16 bytes, nullable sets and keys256 sets. A block of 50000 rows holds several
-- chunks of a set packed in chunks. In order, runs of the sorting prefix are shorter and longer than 256 rows.

DROP TABLE IF EXISTS t_keys_fixed_chunks;
DROP TABLE IF EXISTS t_keys_fixed_chunks_in_order;
DROP TABLE IF EXISTS t_keys_fixed_chunks_fan_out;

CREATE TABLE t_keys_fixed_chunks
(
    a Int64, b Int64, c Int64, cn Nullable(Int64), c32 UInt32,
    f3 FixedString(3), f3n Nullable(FixedString(3)), f20 FixedString(20), f20n Nullable(FixedString(20)), w UInt16, u UInt8, q UInt32,
    c50 Nullable(Int64), c99 Nullable(Int64)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_keys_fixed_chunks
SELECT
    n, n * 7, n * 13, if(number % 9 = 3, NULL, n * 13), toUInt32(n),
    toFixedString(reinterpretAsString(toUInt32(n * 1003)), 3) AS f, if(number % 17 = 5, NULL, f),
    toFixedString(concat(f, 'abcdefghijklmnopq'), 20) AS f20, if(number % 13 = 4, NULL, f20),
    bitAnd(n, 65535), number % 5, number % 3,
    if(intHash32(number) % 100 < 50, NULL, n * 13), if(intHash32(number) % 100 < 99, NULL, n * 13)
FROM (SELECT number, toInt64(number % 16700) AS n FROM numbers(50000));

-- Runs of `a` cycle over the lengths 1, 7, 255, 256, 300 and 600.
CREATE TABLE t_keys_fixed_chunks_in_order (a Int64, b Int64, cn Nullable(Int64), c32 UInt32, f3 FixedString(3), u UInt8)
ENGINE = MergeTree ORDER BY a;

INSERT INTO t_keys_fixed_chunks_in_order
SELECT
    intDiv(number, 1419) * 6 + multiIf(number % 1419 < 1, 0, number % 1419 < 8, 1, number % 1419 < 263, 2, number % 1419 < 519, 3, number % 1419 < 819, 4, 5),
    (number % 11) * 1000000000007, if(number % 13 = 2, NULL, number % 17), toUInt32(number % 37) * 1000003,
    toFixedString(reinterpretAsString(toUInt32(number % 70001)), 3), number % 3
FROM numbers(1419 * 35);
OPTIMIZE TABLE t_keys_fixed_chunks_in_order FINAL;

-- 100 rows per key, so that a probe block is cut by `max_joined_block_size_rows` and resumed many times.
CREATE TABLE t_keys_fixed_chunks_fan_out (f3 FixedString(3), u UInt8, k UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_keys_fixed_chunks_fan_out
SELECT toFixedString(reinterpretAsString(toUInt32(intDiv(number, 100) * 7 * 1003)), 3), intDiv(number, 100) % 5, number FROM numbers(50000);

SET max_block_size = 100000, preferred_block_size_bytes = 0, preferred_max_column_in_block_size_bytes = 0;

-- Keys of other widths, with and without Nullable.
SELECT 'group by f3, u, q', count(), sum(cityHash64(toString((f3, u, q, n)))) FROM (SELECT f3, u, q, count() AS n FROM t_keys_fixed_chunks GROUP BY f3, u, q);
SELECT 'group by f3, u', count(), sum(cityHash64(toString((f3, u, n)))) FROM (SELECT f3, u, count() AS n FROM t_keys_fixed_chunks GROUP BY f3, u);
SELECT 'group by f3n, u, q', count(), sum(cityHash64(toString((f3n, u, q, n)))) FROM (SELECT f3n, u, q, count() AS n FROM t_keys_fixed_chunks GROUP BY f3n, u, q);
SELECT 'group by f20, w', count(), sum(cityHash64(toString((f20, w, n)))) FROM (SELECT f20, w, count() AS n FROM t_keys_fixed_chunks GROUP BY f20, w);
SELECT 'group by f20n, w', count(), sum(cityHash64(toString((f20n, w, n)))) FROM (SELECT f20n, w, count() AS n FROM t_keys_fixed_chunks GROUP BY f20n, w);
SELECT 'top-k f3, u, q', groupArray((hex(f3), u, q, n)) FROM
(SELECT f3, u, q, count() AS n FROM t_keys_fixed_chunks GROUP BY f3, u, q ORDER BY f3, u, q LIMIT 10)
SETTINGS enable_group_by_top_k_optimization = 1;
SELECT 'distinct f3, u, q', count(), sum(cityHash64(toString((f3, u, q)))) FROM (SELECT DISTINCT f3, u, q FROM t_keys_fixed_chunks);
SELECT 'distinct f3n, u, q', count(), sum(cityHash64(toString((f3n, u, q)))) FROM (SELECT DISTINCT f3n, u, q FROM t_keys_fixed_chunks);
SELECT 'distinct f20, w', count(), sum(cityHash64(toString((f20, w)))) FROM (SELECT DISTINCT f20, w FROM t_keys_fixed_chunks);
SELECT 'distinct f20n, w', count(), sum(cityHash64(toString((f20n, w)))) FROM (SELECT DISTINCT f20n, w FROM t_keys_fixed_chunks);
SELECT 'in f3, u', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (f3, u) IN (SELECT f3, u FROM t_keys_fixed_chunks WHERE a % 3 = 0);
SELECT 'in f3n, u', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (f3n, u) IN (SELECT f3n, u FROM t_keys_fixed_chunks WHERE a % 3 = 0);
SELECT 'in f3n, u transform_null_in', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (f3n, u) IN (SELECT f3n, u FROM t_keys_fixed_chunks WHERE a % 3 = 0) SETTINGS transform_null_in = 1;
SELECT 'join hash f3, u', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT f3, u, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r ON l.f3 = r.f3 AND l.u = r.u
SETTINGS join_algorithm = 'hash';
SELECT 'join parallel_hash f3, u', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT f3, u, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r ON l.f3 = r.f3 AND l.u = r.u
SETTINGS join_algorithm = 'parallel_hash', max_threads = 8;
SELECT 'join fan-out hash f3, u', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN t_keys_fixed_chunks_fan_out AS r ON l.f3 = r.f3 AND l.u = r.u
SETTINGS join_algorithm = 'hash', max_joined_block_size_rows = 1000;
SELECT 'join fan-out parallel_hash f3, u', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN t_keys_fixed_chunks_fan_out AS r ON l.f3 = r.f3 AND l.u = r.u
SETTINGS join_algorithm = 'parallel_hash', max_threads = 8, max_joined_block_size_rows = 1000;
SELECT 'join hash build with NULL keys f3n, u', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT f3n, u, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r ON l.f3 = r.f3n AND l.u = r.u
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = false;
SELECT 'asof join build with NULL asof keys f3, u', count(), sum(cityHash64(toString((l.a, l.q, r.t)))) FROM t_keys_fixed_chunks AS l
ASOF INNER JOIN
(
    SELECT toFixedString(reinterpretAsString(toUInt32(number % 10000 * 1003)), 3) AS f3, toUInt8(number % 5) AS u,
        if(number % 10000 >= 6000 OR number >= 20000, NULL, toInt64(number % 10000)) AS t
    FROM numbers(30000)
) AS r ON l.f3 = r.f3 AND l.u = r.u AND l.a >= r.t
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', query_plan_join_swap_table = false, max_block_size = 10000;
SELECT 'asof join parallel build with NULL asof keys f3, u', count(), sum(cityHash64(toString((l.a, l.q, r.t)))) FROM t_keys_fixed_chunks AS l
ASOF INNER JOIN
(
    SELECT toFixedString(reinterpretAsString(toUInt32(number % 10000 * 1003)), 3) AS f3, toUInt8(number % 5) AS u,
        if(number % 10000 >= 6000 OR number >= 20000, NULL, toInt64(number % 10000)) AS t
    FROM numbers(30000)
) AS r ON l.f3 = r.f3 AND l.u = r.u AND l.a >= r.t
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 8, query_plan_join_swap_table = false, max_block_size = 10000;
SELECT 'asof join parallel build with 99% NULL asof keys a, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.t)))) FROM t_keys_fixed_chunks AS l
ASOF INNER JOIN
(
    SELECT toInt64(number % 16700) AS a, a * 7 AS b, a * 13 AS c, if(number % 100 = 0, toInt64(number % 16700) - 5, NULL) AS t
    FROM numbers(100000)
) AS r ON l.a = r.a AND l.b = r.b AND l.c = r.c AND l.a >= r.t
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 8, query_plan_join_swap_table = false;
SELECT 'in order a, f3, u', count(), sum(cityHash64(toString((a, f3, u, n)))) FROM
(SELECT a, f3, u, count() AS n FROM t_keys_fixed_chunks_in_order GROUP BY a, f3, u)
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 1;
SELECT 'distinct in order a, f3, u', count(), sum(cityHash64(toString((a, f3, u)))) FROM
(SELECT DISTINCT a, f3, u FROM t_keys_fixed_chunks_in_order)
SETTINGS optimize_distinct_in_order = 1, optimize_read_in_order = 1, max_threads = 1;
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT a, f3, u, count() FROM t_keys_fixed_chunks_in_order GROUP BY a, f3, u
    SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 1)
WHERE explain ILIKE '%AggregatingInOrderTransform%';
SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT DISTINCT a, f3, u FROM t_keys_fixed_chunks_in_order
    SETTINGS optimize_distinct_in_order = 1, optimize_read_in_order = 1, max_threads = 1)
WHERE explain ILIKE '%DistinctSortedStreamTransform%';

-- Nullable keys.
SELECT 'group by a, b, cn', count(), sum(cityHash64(toString((a, b, cn, n)))) FROM (SELECT a, b, cn, count() AS n FROM t_keys_fixed_chunks GROUP BY a, b, cn);
SELECT 'group by c32, cn', count(), sum(cityHash64(toString((c32, cn, n)))) FROM (SELECT c32, cn, count() AS n FROM t_keys_fixed_chunks GROUP BY c32, cn);
SELECT 'two-level external a, b, cn', count(), sum(cityHash64(toString((a, b, cn, n)))) FROM (SELECT a, b, cn, count() AS n FROM t_keys_fixed_chunks GROUP BY a, b, cn)
SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
SELECT 'top-k a, b, cn', groupArray((a, b, cn, n)) FROM
(SELECT a, b, cn, count() AS n FROM t_keys_fixed_chunks GROUP BY a, b, cn ORDER BY a, b, cn LIMIT 10)
SETTINGS enable_group_by_top_k_optimization = 1;
SELECT 'distinct a, b, cn', count(), sum(cityHash64(toString((a, b, cn)))) FROM (SELECT DISTINCT a, b, cn FROM t_keys_fixed_chunks);
SELECT 'distinct c32, cn', count(), sum(cityHash64(toString((c32, cn)))) FROM (SELECT DISTINCT c32, cn FROM t_keys_fixed_chunks);
SELECT 'in a, b, cn', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (a, b, cn) IN (SELECT a, b, cn FROM t_keys_fixed_chunks WHERE a % 3 = 0);
SELECT 'in a, b, cn transform_null_in', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (a, b, cn) IN (SELECT a, b, cn FROM t_keys_fixed_chunks WHERE a % 3 = 0) SETTINGS transform_null_in = 1;
SELECT 'in order a, cn', count(), sum(cityHash64(toString((a, cn, n)))) FROM
(SELECT a, cn, count() AS n FROM t_keys_fixed_chunks_in_order GROUP BY a, cn)
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 1;
SELECT 'distinct in order a, cn', count(), sum(cityHash64(toString((a, cn)))) FROM
(SELECT DISTINCT a, cn FROM t_keys_fixed_chunks_in_order)
SETTINGS optimize_distinct_in_order = 1, optimize_read_in_order = 1, max_threads = 1;

-- keys256 without Nullable.
SELECT 'group by a, b, c', count(), sum(cityHash64(toString((a, b, c, n)))) FROM (SELECT a, b, c, count() AS n FROM t_keys_fixed_chunks GROUP BY a, b, c);
SELECT 'group by c32, b, c', count(), sum(cityHash64(toString((c32, b, c, n)))) FROM (SELECT c32, b, c, count() AS n FROM t_keys_fixed_chunks GROUP BY c32, b, c);
SELECT 'top-k a, b, c', groupArray((a, b, c, n)) FROM
(SELECT a, b, c, count() AS n FROM t_keys_fixed_chunks GROUP BY a, b, c ORDER BY a, b, c LIMIT 10)
SETTINGS enable_group_by_top_k_optimization = 1;
SELECT 'distinct c32, b, c', count(), sum(cityHash64(toString((c32, b, c)))) FROM (SELECT DISTINCT c32, b, c FROM t_keys_fixed_chunks);
SELECT 'in c32, b, c', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (c32, b, c) IN (SELECT c32, b, c FROM t_keys_fixed_chunks WHERE a % 3 = 0);
-- A key with NULLs at 99% and at 50% of the rows: the probe and the set skip the rows with NULLs.
SELECT 'in a, b, c99', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (a, b, c99) IN (SELECT a, b, c FROM t_keys_fixed_chunks WHERE a % 3 = 0);
SELECT 'in a, b, c50', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (a, b, c50) IN (SELECT a, b, c FROM t_keys_fixed_chunks WHERE a % 3 = 0);
SELECT 'set c32, b, c99', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (c32, b, c) IN (SELECT c32, b, c99 FROM t_keys_fixed_chunks);
SELECT 'set c32, b, c50', count(), sum(cityHash64(toString((a, q)))) FROM t_keys_fixed_chunks
WHERE (c32, b, c) IN (SELECT c32, b, c50 FROM t_keys_fixed_chunks);
SELECT 'join hash c32, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT c32, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r USING (c32, b, c)
SETTINGS join_algorithm = 'hash';
SELECT 'join hash amac c32, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT c32, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r USING (c32, b, c)
SETTINGS join_algorithm = 'hash', enable_amac_in_hash_join = 'on';
SELECT 'join parallel_hash c32, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT c32, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r USING (c32, b, c)
SETTINGS join_algorithm = 'parallel_hash', max_threads = 8;
SELECT 'join parallel_hash 32 threads c32, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT c32, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r USING (c32, b, c)
SETTINGS join_algorithm = 'parallel_hash', max_threads = 32;
SELECT 'join hash probe with 99% NULL keys a, b, c99', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT a, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r ON l.a = r.a AND l.b = r.b AND l.c99 = r.c
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = false;
SELECT 'join hash OR with 99% NULL keys a, b, c99', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
INNER JOIN (SELECT DISTINCT a, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r
ON (l.a = r.a AND l.b = r.b AND l.c99 = r.c) OR (l.a = r.a AND l.b = r.b AND l.c50 = r.c)
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = false;
-- The second disjunct searches the rows that the first did not match, by row lists: 1% of the rows.
SELECT 'left any join hash OR over row lists a, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
LEFT ANY JOIN (SELECT DISTINCT a, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE a % 100 != 0) AS r
ON (l.a = r.a AND l.b = r.b AND l.c = r.c) OR (l.a + 1 = r.a AND l.b + 7 = r.b AND l.c + 13 = r.c)
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = false;
SELECT 'left join hash with an ON filter on the probe a, b, c', count(), sum(cityHash64(toString((l.a, l.q, r.k)))) FROM t_keys_fixed_chunks AS l
LEFT JOIN (SELECT DISTINCT a, b, c, a % 5 AS k FROM t_keys_fixed_chunks WHERE q = 1) AS r ON l.a = r.a AND l.b = r.b AND l.c = r.c AND l.a % 100 = 0
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = false;
-- A nullable key without NULLs, a residual condition and a build too small to prefetch: the probe is resumed many times.
SELECT 'left join hash resumed with a residual condition a, b, toNullable(c)', count(), sum(cityHash64(toString((l.a, l.q, r.q)))) FROM t_keys_fixed_chunks AS l
LEFT JOIN (SELECT a, b, c, q FROM t_keys_fixed_chunks WHERE a < 1000) AS r ON l.a = r.a AND l.b = r.b AND toNullable(l.c) = r.c AND l.q < r.q
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_joined_block_size_rows = 100, query_plan_join_swap_table = false;
SELECT 'left join hash amac resumed with a residual condition a, b, toNullable(c)', count(), sum(cityHash64(toString((l.a, l.q, r.q)))) FROM t_keys_fixed_chunks AS l
LEFT JOIN (SELECT a, b, c, q FROM t_keys_fixed_chunks WHERE a < 1000) AS r ON l.a = r.a AND l.b = r.b AND toNullable(l.c) = r.c AND l.q < r.q
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_joined_block_size_rows = 100, query_plan_join_swap_table = false, enable_amac_in_hash_join = 'on';
SELECT 'in order a, c32, b', count(), sum(cityHash64(toString((a, c32, b, n)))) FROM
(SELECT a, c32, b, count() AS n FROM t_keys_fixed_chunks_in_order GROUP BY a, c32, b)
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 1;
SELECT 'distinct in order a, c32, b', count(), sum(cityHash64(toString((a, c32, b)))) FROM
(SELECT DISTINCT a, c32, b FROM t_keys_fixed_chunks_in_order)
SETTINGS optimize_distinct_in_order = 1, optimize_read_in_order = 1, max_threads = 1;

-- A block of 300000 keys128 keys outgrows the cache, so it is packed in chunks, in the layout of a whole block.
SELECT 'group by keys128 big block', count(), sum(cityHash64(toString((k, c, n)))) FROM
(SELECT toUInt32(number % 7) AS c, number % 20011 AS k, count() AS n FROM numbers(300000) GROUP BY c, k)
SETTINGS max_block_size = 300000, enable_adaptive_aggregator = 0;
SELECT 'group by keys128 big block adaptive', count(), sum(cityHash64(toString((k, c, n)))) FROM
(SELECT toUInt32(number % 7) AS c, number % 20011 AS k, count() AS n FROM numbers(300000) GROUP BY c, k)
SETTINGS max_block_size = 300000, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 100;
SELECT 'distinct keys128 big block', count(), sum(cityHash64(toString((k, c)))) FROM
(SELECT DISTINCT toUInt32(number % 7) AS c, number % 20011 AS k FROM numbers(300000))
SETTINGS max_block_size = 300000;

DROP TABLE t_keys_fixed_chunks_fan_out;
DROP TABLE t_keys_fixed_chunks_in_order;
DROP TABLE t_keys_fixed_chunks;
