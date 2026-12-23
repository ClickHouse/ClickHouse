-- TOLERANCE bounds how far apart left and matched right ASOF keys may be.

DROP TABLE IF EXISTS trades;
DROP TABLE IF EXISTS quotes;

CREATE TABLE quotes (sym UInt32, t DateTime64(3), bid Float64)
ENGINE = MergeTree ORDER BY (sym, t);

INSERT INTO quotes VALUES
    (1, '2024-01-01 09:59:58.000', 9.5),
    (2, '2024-01-01 09:00:00.000', 8.5);

CREATE TABLE trades (sym UInt32, t DateTime64(3))
ENGINE = MergeTree ORDER BY (sym, t);

INSERT INTO trades VALUES
    (1, '2024-01-01 10:00:00.000'),
    (2, '2024-01-01 10:00:00.000'),
    (3, '2024-01-01 10:00:00.000');

SELECT '-- ASOF LEFT and INNER JOIN semantics';
SELECT tr.sym, q.bid
FROM trades AS tr
ASOF LEFT JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
ORDER BY tr.sym
SETTINGS join_use_nulls = 1;

SELECT tr.sym, q.bid
FROM trades AS tr
ASOF LEFT JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
ORDER BY tr.sym
SETTINGS join_use_nulls = 0;

SELECT tr.sym, q.bid
FROM trades AS tr
ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
ORDER BY tr.sym;

SELECT tr.sym, q.bid
FROM trades AS tr
ASOF LEFT JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t
ORDER BY tr.sym
SETTINGS join_use_nulls = 1;

SELECT '-- Inclusive bound and +1ms miss across >, >=, <, <=, and reversed operands';
WITH
    base AS (SELECT 1 AS s, toDateTime64('2024-01-01 10:00:00.000', 3) AS t),
    earlier_5s AS (SELECT 1 AS s, toDateTime64('2024-01-01 09:59:55.000', 3) AS t),
    earlier_5s_1ms AS (SELECT 1 AS s, toDateTime64('2024-01-01 09:59:54.999', 3) AS t),
    later_5s AS (SELECT 1 AS s, toDateTime64('2024-01-01 10:00:05.000', 3) AS t),
    later_5s_1ms AS (SELECT 1 AS s, toDateTime64('2024-01-01 10:00:05.001', 3) AS t)
SELECT
    (SELECT count() FROM base AS l ASOF JOIN earlier_5s AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 5 SECOND),
    (SELECT count() FROM base AS l ASOF JOIN earlier_5s_1ms AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 5 SECOND),
    (SELECT count() FROM base AS l ASOF JOIN earlier_5s AS r ON l.s = r.s AND l.t > r.t TOLERANCE INTERVAL 5 SECOND),
    (SELECT count() FROM base AS l ASOF JOIN later_5s AS r ON l.s = r.s AND l.t <= r.t TOLERANCE INTERVAL 5 SECOND),
    (SELECT count() FROM base AS l ASOF JOIN later_5s_1ms AS r ON l.s = r.s AND l.t < r.t TOLERANCE INTERVAL 5 SECOND),
    (SELECT count() FROM base AS l ASOF JOIN earlier_5s AS r ON l.s = r.s AND r.t <= l.t TOLERANCE INTERVAL 5 SECOND);

SELECT '-- USING, constant folding, Nullable/LowCardinality bounds, and chained joins';
WITH
    tr AS (SELECT 1 AS sym, toDateTime64('2024-01-01 10:00:00.000', 3) AS t),
    q_2s AS (SELECT 1 AS sym, toDateTime64('2024-01-01 09:59:58.000', 3) AS t),
    q_1h AS (SELECT 1 AS sym, toDateTime64('2024-01-01 09:00:00.000', 3) AS t),
    INTERVAL 5 SECOND AS lag
SELECT
    (SELECT count() FROM tr ASOF JOIN q_2s ON tr.sym = q_2s.sym AND tr.t >= q_2s.t TOLERANCE 5000),
    (SELECT count() FROM tr ASOF JOIN q_1h USING (sym, t) TOLERANCE INTERVAL 5 SECOND),
    (SELECT count() FROM tr ASOF JOIN q_2s ON tr.sym = q_2s.sym AND tr.t >= q_2s.t TOLERANCE 2000 + 3000),
    (SELECT count() FROM tr ASOF JOIN q_2s ON tr.sym = q_2s.sym AND tr.t >= q_2s.t TOLERANCE lag),
    (SELECT count() FROM tr ASOF JOIN tr AS r ON tr.sym = r.sym AND tr.t >= r.t TOLERANCE 0),
    (SELECT count() FROM tr ASOF JOIN q_2s ON tr.sym = q_2s.sym AND tr.t >= q_2s.t TOLERANCE toNullable(INTERVAL 5 SECOND)),
    (SELECT count() FROM tr ASOF JOIN q_2s ON tr.sym = q_2s.sym AND tr.t >= q_2s.t TOLERANCE toLowCardinality(toNullable(5000))),
    (SELECT count() FROM (SELECT 1 AS sym, 10 AS t) AS l
        ASOF JOIN (SELECT 1 AS sym, 9 AS t) AS r ON l.sym = r.sym AND l.t >= r.t TOLERANCE 5
        INNER JOIN (SELECT 1 AS sym) AS r2 ON l.sym = r2.sym);

SELECT '-- Key types: temporal units, Decimal scale, integer overflow, Float32 ULP & Inf';
SELECT count() FROM (SELECT 1 AS s, toDate('2024-01-10') AS t) AS l
ASOF JOIN (SELECT 1 AS s, toDate('2024-01-08') AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 2 DAY;

SELECT count() FROM (SELECT 1 AS s, toDate('2024-01-10') AS t) AS l
ASOF JOIN (SELECT 1 AS s, toDate('2024-01-08') AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 1;

SELECT count() FROM (SELECT 1 AS s, toDateTime('2024-01-01 10:00:05') AS t) AS l
ASOF JOIN (SELECT 1 AS s, toDateTime('2024-01-01 10:00:00') AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 5 SECOND;

SELECT count() FROM (SELECT 1 AS s, toDateTime64('2024-01-01 10:00:10.000000000', 9) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toDateTime64('2024-01-01 10:00:00.000000000', 9) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 10 SECOND;

SELECT count() FROM (SELECT 1 AS s, toNullable(toDateTime64('2024-01-01 10:00:05.000', 3)) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toNullable(toDateTime64('2024-01-01 10:00:00.000', 3)) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE INTERVAL 5 SECOND;

SELECT count() FROM (SELECT 1 AS s, toDecimal64(2.00, 2) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toDecimal64(1.00, 2) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 1.50;

SELECT count() FROM (SELECT 1 AS s, toDecimal64(2.00, 2) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toDecimal64(1.00, 2) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 0.50;

SELECT count() FROM (SELECT 1 AS s, toUInt8(255) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toUInt8(250) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 10;

SELECT count() FROM (SELECT 1 AS s, toUInt8(255) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toUInt8(250) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 4;

SELECT count() FROM (SELECT 1 AS s, toInt64(9223372036854775807) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toInt64(-9223372036854775808) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 9223372036854775807;

SELECT count() FROM (SELECT 1 AS s, toFloat32(16777218) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toFloat32(16777216) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 1.5;

SELECT count() FROM (SELECT 1 AS s, toFloat32(16777218) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toFloat32(16777216) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 2.0;

SELECT count() FROM (SELECT 1 AS s, toFloat32(1.05) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toFloat32(1.00) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 0.1;

SELECT count() FROM (SELECT 1 AS s, toFloat64(inf) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toFloat64(1.0) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 10.0;

SELECT count() FROM (SELECT 1 AS s, toFloat64(inf) AS t) AS l
ASOF JOIN (SELECT 1 AS s, toFloat64(inf) AS t) AS r ON l.s = r.s AND l.t >= r.t TOLERANCE 10.0;

SELECT '-- Algorithms, plan serialization, stats cache, AST formatting, and EXPLAIN';
SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
SETTINGS join_algorithm = 'parallel_hash';

SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
SETTINGS join_algorithm = 'full_sorting_merge, hash';

SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
SETTINGS serialize_query_plan = 1;

SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE 5000
SETTINGS serialize_query_plan = 1;

SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
SETTINGS collect_hash_table_stats_during_joins = 1;

SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 2 HOUR
SETTINGS collect_hash_table_stats_during_joins = 1;

SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
ON tr.sym = q.sym AND tr.t >= q.t
SETTINGS collect_hash_table_stats_during_joins = 1;

SELECT formatQuerySingleLine(
    'SELECT 1 FROM t1 ASOF LEFT JOIN t2 ON t1.a = t2.a AND t1.t >= t2.t TOLERANCE INTERVAL 5 SECOND');

SELECT count() > 0
FROM
(
    EXPLAIN PLAN actions = 1
    SELECT count() FROM trades AS tr ASOF JOIN quotes AS q
    ON tr.sym = q.sym AND tr.t >= q.t TOLERANCE INTERVAL 5 SECOND
)
WHERE explain LIKE '%ASOF tolerance:%5%';

DROP TABLE trades;
DROP TABLE quotes;
