-- Without `uniq` or `uniq_v2` statistics, the distinct count of a column was a guess of 10% of its rows. The bounds of
-- `basic` and `minmax` statistics bound it by the span of the values, `max - min + 1`, for the types whose values are
-- integers (unscaled for `Decimal` and `DateTime64`), which is used if the non-NULL rows average at least 10 per value of
-- the span. A key with gaps, whose span is close to the rows, and a sparse key or a timestamp, whose span is above the
-- rows, keep the guess, at most the span. The distinct counts estimate the groups of an aggregation, shown as `a[N]` in
-- the `Join` line, the rows of an equality and the rows of a join.

SET explain_query_plan_default = 'legacy';
SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET use_statistics = 1;
-- The parts are small: load their statistics whatever their number of marks.
SET min_marks_per_part_to_load_statistics = 0;
SET enable_parallel_replicas = 0;
-- Pinned because the test asserts on the estimates in the `Join` line.
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_span;
DROP TABLE IF EXISTS t_orders;
DROP TABLE IF EXISTS t_items;
DROP TABLE IF EXISTS t_span_minmax;
DROP TABLE IF EXISTS t_span_parts;
DROP TABLE IF EXISTS t_dim;

-- 10000 rows in one part, with `basic` statistics alone.
CREATE TABLE t_span
(
    id UInt64,
    u UInt8,
    d Date,
    n Nullable(UInt8),
    lc LowCardinality(UInt16),
    lcn LowCardinality(Nullable(UInt16)),
    e Enum8('a' = -3, 'b' = 0, 'c' = 5),
    ip IPv4,
    b Bool,
    i128 Int128,
    dec Decimal(9, 2),
    dt64 DateTime64(3),
    extremes Int64,
    sparse UInt64,
    f Float64,
    mostly_null Nullable(UInt16)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', auto_statistics_types = 'basic';

INSERT INTO t_span SELECT
    number,
    number % 5,
    toDate('2026-01-01') + number % 30,
    if(number % 3 = 0, NULL, number % 7),
    number % 11,
    if(number % 2 = 0, NULL, number % 13),
    ['a', 'b', 'c'][number % 3 + 1],
    toIPv4('10.0.0.0') + number % 13,
    number % 2,
    toInt128(number % 9) - 4,
    toDecimal32(100 + number % 101, 2) / 100,
    toDateTime64('2026-01-01 00:00:00', 3) + toIntervalMillisecond(number % 17),
    if(number % 2 = 0, -9223372036854775808, 9223372036854775807),
    number * 1000,
    (number % 5) / 2,
    if(number % 10 = 0, intDiv(number, 10) % 200, NULL)
FROM numbers(10000);
OPTIMIZE TABLE t_span FINAL;

CREATE TABLE t_dim (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_dim SELECT number FROM numbers(1000);
OPTIMIZE TABLE t_dim FINAL;

SELECT '-- the true distinct counts';
SELECT uniqExact(u), uniqExact(d), uniqExact(n), uniqExact(lc), uniqExact(lcn), uniqExact(e), uniqExact(ip), uniqExact(b),
    uniqExact(i128), uniqExact(dec), uniqExact(dt64), uniqExact(extremes), uniqExact(sparse), uniqExact(f), uniqExact(mostly_null)
FROM t_span;

-- `a[N]` is the estimate of the groups. The join is on the count `c`, so that it does not depend on the type of the key.
SELECT '-- UInt8 0..4: 5';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT u, count() AS c FROM t_span GROUP BY u) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Date with 30 days: 30';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT d, count() AS c FROM t_span GROUP BY d) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Nullable(UInt8) 0..6 in 6666 non-NULL rows: 7';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT n, count() AS c FROM t_span GROUP BY n) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- LowCardinality(UInt16) 0..10: 11';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT lc, count() AS c FROM t_span GROUP BY lc) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- LowCardinality(Nullable(UInt16)) 0..12 in 5000 non-NULL rows: 13';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT lcn, count() AS c FROM t_span GROUP BY lcn) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Enum8 with the values -3, 0 and 5: the span 9 bounds the 3 values';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT e, count() AS c FROM t_span GROUP BY e) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- IPv4 10.0.0.0..10.0.0.12: 13';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT ip, count() AS c FROM t_span GROUP BY ip) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Bool: 2';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT b, count() AS c FROM t_span GROUP BY b) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Int128 -4..4: 9';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT i128, count() AS c FROM t_span GROUP BY i128) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Decimal(9, 2) 1.00..2.00: the span of the unscaled values, 101, not 2';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT dec, count() AS c FROM t_span GROUP BY dec) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- DateTime64(3) over 17 milliseconds: the span of the unscaled values, 17, not 1';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT dt64, count() AS c FROM t_span GROUP BY dt64) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- the extremes of Int64: the span saturates above the rows, the guess of 1000';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT extremes, count() AS c FROM t_span GROUP BY extremes) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- a sparse key, with a span above the rows: the guess of 1000';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT sparse, count() AS c FROM t_span GROUP BY sparse) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- Float64 has no span: the guess of 1000';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT f, count() AS c FROM t_span GROUP BY f) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
-- 0..199 in 1000 non-NULL rows, 5 per value, are too few for a distinct count, but the span is below the guess.
SELECT '-- Nullable(UInt16) 0..199 in 1000 non-NULL rows: the guess of 1000 bounded by the span 200';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT mostly_null, count() AS c FROM t_span GROUP BY mostly_null) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';

-- With a distinct count, an equality on a value that is not the default is estimated at the non-NULL rows divided by
-- it, instead of the default selectivity of 1%.
SELECT '-- u = 3: 10000 / 5 = 2000 rows';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT * FROM t_span WHERE u = 3) AS a ON t_dim.k = a.id) WHERE explain LIKE '%Join:%';
SELECT '-- f = 1.5 has no distinct count: 1% of 10000 rows';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT * FROM t_span WHERE f = 1.5) AS a ON t_dim.k = a.id) WHERE explain LIKE '%Join:%';

-- 999 rows of each side, and 5 distinct values of `u`: 999 * 999 / 5 = 199600 rows, while the guess of the distinct
-- values capped at the rows gave 999 * 999 / 999 = 999.
SELECT '-- self join on u';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_span AS t1 JOIN t_span AS t2 ON t1.u = t2.u WHERE t1.id < 1000 AND t2.id < 1000)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT count() FROM t_span AS t1 JOIN t_span AS t2 ON t1.u = t2.u WHERE t1.id < 1000 AND t2.id < 1000;

-- Keys with gaps, as the order keys of TPC-H, which use 8 of every 32 values: 1500 orders with the keys 1..5988, and 4
-- items of each in 6000 rows. The span 5988 is below the rows of the items, but far above the 1500 values. Taken as their
-- distinct count, it made the key of the items look unique and the join 1500 rows. Both keys keep the guess, which the
-- join order does not take, so the join keeps the rows of the larger side.
CREATE TABLE t_orders (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_orders SELECT intDiv(number, 8) * 32 + number % 8 + 1 FROM numbers(1500);
CREATE TABLE t_items (k UInt64, n UInt8) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'basic';
INSERT INTO t_items SELECT k, n FROM t_orders ARRAY JOIN range(4) AS n;
OPTIMIZE TABLE t_orders FINAL;
OPTIMIZE TABLE t_items FINAL;

SELECT '-- keys with gaps: the rows of the larger side';
SELECT min(k), max(k), uniqExact(k), count() FROM t_items;
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_orders AS o JOIN t_items AS i ON o.k = i.k)
WHERE explain LIKE '%Join:%' OR explain LIKE '%ResultRows%';
SELECT count() FROM t_orders AS o JOIN t_items AS i ON o.k = i.k;

-- `minmax` statistics have bounds, but no NULL count: the span is compared with all rows.
CREATE TABLE t_span_minmax (id UInt64, u UInt8, n Nullable(UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'minmax';
INSERT INTO t_span_minmax SELECT number, number % 5, if(number % 3 = 0, NULL, number % 7) FROM numbers(10000);
OPTIMIZE TABLE t_span_minmax FINAL;

SELECT '-- minmax, UInt8 0..4: 5';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT u, count() AS c FROM t_span_minmax GROUP BY u) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';
SELECT '-- minmax, Nullable(UInt8) 0..6: 7';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT n, count() AS c FROM t_span_minmax GROUP BY n) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';

-- The statistics of the parts are merged at query time: the span of the merged bounds, compared with the rows of both.
CREATE TABLE t_span_parts (id UInt64, u UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'basic';
SYSTEM STOP MERGES t_span_parts;
INSERT INTO t_span_parts SELECT number, number % 5 FROM numbers(1000);
INSERT INTO t_span_parts SELECT number, 10 + number % 5 FROM numbers(1000);

SELECT '-- two parts with the values 0..4 and 10..14: the span 15 bounds the 10 values';
SELECT trimLeft(explain) FROM (EXPLAIN keep_logical_steps = 1, actions = 1
    SELECT * FROM t_dim JOIN (SELECT u, count() AS c FROM t_span_parts GROUP BY u) AS a ON t_dim.k = a.c) WHERE explain LIKE '%Join:%';

DROP TABLE t_span;
DROP TABLE t_orders;
DROP TABLE t_items;
DROP TABLE t_span_minmax;
DROP TABLE t_span_parts;
DROP TABLE t_dim;
