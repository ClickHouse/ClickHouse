-- With `join_use_nulls`, an outer join converted to inner outputs the columns of the side it padded with NULLs
-- through `toNullable`, and a predicate inferred on the other side through `CAST(..., 'Nullable(T)')`. Below
-- the join these casts change no value, and the pushed-down filters remove them, so that indexes on
-- expressions of the columns are used as with an INNER JOIN.

SET enable_analyzer = 1;
SET join_use_nulls = 1;
SET query_plan_filter_push_down = 1;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS l_key;
DROP TABLE IF EXISTS r;
DROP TABLE IF EXISTS r_skip;
DROP TABLE IF EXISTS r_offset;
DROP TABLE IF EXISTS r_tz;
DROP TABLE IF EXISTS r_lc;
DROP TABLE IF EXISTS r_flag;
DROP TABLE IF EXISTS r_nullable_key;
DROP TABLE IF EXISTS b_raw;
DROP TABLE IF EXISTS b_nullable;

-- `Memory`, so that `force_primary_key` concerns only the other table.
CREATE TABLE l (k UInt64) ENGINE = Memory;
-- The table preserved by the outer join, sorted by an expression of the join key.
CREATE TABLE l_key (d DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(d) SETTINGS index_granularity = 1;
CREATE TABLE r (k UInt64, d DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(d) SETTINGS index_granularity = 1;
CREATE TABLE r_skip (k UInt64, d DateTime('UTC'), INDEX i toDate(d) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE r_offset (k UInt64, s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
-- A key on a function that has no `IFunction`.
CREATE TABLE r_tz (k UInt64, d DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(toTimezone(d, 'Asia/Tokyo')) SETTINGS index_granularity = 1;
-- `toNullable` of a `LowCardinality(String)` column has type `LowCardinality(Nullable(String))`.
CREATE TABLE r_lc (k UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY lower(s) SETTINGS index_granularity = 1;
CREATE TABLE r_flag (k UInt64, flag UInt8) ENGINE = MergeTree ORDER BY flag SETTINGS index_granularity = 1;
CREATE TABLE r_nullable_key (k UInt64, d DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(toNullable(d)) SETTINGS index_granularity = 1, allow_nullable_key = 1;
-- A `Bool` column may hold a byte other than 0 and 1, which `CAST` to `Bool` changes to 1.
CREATE TABLE b_raw (k UInt64, b Bool) ENGINE = Memory;
CREATE TABLE b_nullable (b Nullable(Bool)) ENGINE = Memory;

INSERT INTO l SELECT number FROM numbers(10);
INSERT INTO r SELECT number, toDateTime('2026-01-01 12:00:00', 'UTC') + toIntervalDay(number) FROM numbers(10);
INSERT INTO l_key SELECT d FROM r;
INSERT INTO r_skip SELECT k, d FROM r;
INSERT INTO r_offset SELECT number, toString(number) FROM numbers(10);
INSERT INTO r_tz SELECT k, d FROM r;
INSERT INTO r_lc SELECT number, 'S' || toString(number) FROM numbers(10);
INSERT INTO r_flag SELECT number, number = 3 FROM numbers(10);
INSERT INTO r_nullable_key SELECT k, d FROM r;
INSERT INTO b_raw SELECT 1, reinterpret(materialize(2::UInt8), 'Bool');
INSERT INTO b_nullable VALUES (true);

SELECT '-- primary key on an expression of the column';
SELECT l.k, r.d FROM l LEFT JOIN r ON l.k = r.k WHERE toDate(r.d) = '2026-01-04' SETTINGS force_primary_key = 1;
SELECT l.k, r.d FROM l LEFT JOIN r ON l.k = r.k WHERE r.d >= '2026-01-04 00:00:00' AND r.d < '2026-01-05 00:00:00' SETTINGS force_primary_key = 1;
SELECT l.k, r.d FROM r RIGHT JOIN l ON r.k = l.k WHERE toDate(r.d) = '2026-01-04' SETTINGS force_primary_key = 1;

SELECT l.k, r_tz.d FROM l LEFT JOIN r_tz ON l.k = r_tz.k WHERE toDate(toTimezone(r_tz.d, 'Asia/Tokyo')) = '2026-01-04' SETTINGS force_primary_key = 1;
SELECT l.k, r_lc.s FROM l LEFT JOIN r_lc ON l.k = r_lc.k WHERE lower(r_lc.s) = 's3' SETTINGS force_primary_key = 1;
-- The condition is a column, which the join still outputs.
SELECT l.k, r_flag.flag FROM l LEFT JOIN r_flag ON l.k = r_flag.k WHERE r_flag.flag SETTINGS force_primary_key = 1;
-- `toNullable` cannot be lifted over `ifNull`, but it is lifted over `toDate` below it.
SELECT l.k, r.d FROM l LEFT JOIN r ON l.k = r.k WHERE ifNull(toDate(r.d), toDate('2000-01-01')) = '2026-01-04' SETTINGS force_primary_key = 1;

SELECT '-- skip index on an expression of the column';
SELECT l.k, r_skip.d FROM l LEFT JOIN r_skip ON l.k = r_skip.k WHERE toDate(r_skip.d) = '2026-01-04' SETTINGS force_data_skipping_indices = 'i';

-- A lookup of rows by their position. `r.k < 100` lets the join be converted to INNER before the set of `IN (subquery)`
-- is built, and `k` is not in the key, so that only the lookup can skip granules.
SELECT '-- _part_offset';
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN indexes = 1 SELECT l.k FROM l INNER JOIN r_offset AS r ON l.k = r.k
        WHERE r.k < 100 AND r._part_starting_offset + r._part_offset IN (SELECT _part_starting_offset + _part_offset FROM r_offset WHERE s = '3'))
        WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules: %/%')
    = (SELECT groupArray(explain) FROM (EXPLAIN indexes = 1 SELECT l.k FROM l LEFT JOIN r_offset AS r ON l.k = r.k
        WHERE r.k < 100 AND r._part_starting_offset + r._part_offset IN (SELECT _part_starting_offset + _part_offset FROM r_offset WHERE s = '3'))
        WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules: %/%');
SELECT l.k, r.s FROM l LEFT JOIN r_offset AS r ON l.k = r.k
WHERE r.k < 100 AND r._part_starting_offset + r._part_offset IN (SELECT _part_starting_offset + _part_offset FROM r_offset WHERE s = '3');

SELECT '-- the predicate inferred on the table preserved by the join';
SELECT l_key.d, r.k FROM l_key LEFT JOIN r ON l_key.d = r.d WHERE toDate(r.d) = '2026-01-04' SETTINGS force_primary_key = 1;
-- The keys are compared after `b_raw.b` is cast to `Nullable(Bool)`, so the inferred predicate keeps the cast.
SELECT count() FROM b_raw LEFT JOIN b_nullable ON b_raw.b = b_nullable.b WHERE b_nullable.b = true;

SELECT '-- FULL JOIN converted to LEFT';
SELECT l_key.d, r.k FROM l_key FULL JOIN r ON l_key.d = r.d WHERE toDate(l_key.d) = '2026-01-04' SETTINGS force_primary_key = 1;

SELECT '-- casts written in the query stay';
SELECT l.k, r.d FROM l INNER JOIN r_nullable_key AS r ON l.k = r.k WHERE toDate(toNullable(r.d)) = '2026-01-04' SETTINGS force_primary_key = 1;
-- The predicate inferred on `a` reads its join key `toNullable(a.d)`.
SELECT a.d, r.k FROM r_nullable_key AS a LEFT JOIN r ON toNullable(a.d) = r.d WHERE toDate(r.d) = '2026-01-04' SETTINGS force_primary_key = 1;
SELECT count() FROM l INNER JOIN b_raw ON l.k = b_raw.k WHERE CAST(b_raw.b, 'Nullable(Bool)') = true;

SELECT '-- functions that see the Nullable type keep it';
SELECT l.k, r.d FROM l LEFT JOIN r ON l.k = r.k WHERE toDate(r.d) = '2026-01-04' AND toTypeName(r.d) = 'Nullable(DateTime(\'UTC\'))';

-- `toUInt64` parses a Nullable string to NULL when it is malformed.
SELECT '-- conversions of strings';
SELECT count() FROM values('k UInt64', 1) AS a LEFT JOIN values('k UInt64, s String', (1, 'bad')) AS b ON a.k = b.k
WHERE b.k = 1 AND isNull(toUInt64(b.s));

-- `b.d * b.d` overflows, which throws unless `decimal_check_overflow = 0`. That setting is only in the subquery,
-- so the new `multiply` created when `toNullable` is lifted over it must use the settings of the subquery.
SELECT '-- settings of a subquery';
SELECT c FROM
(
    SELECT count() AS c FROM values('k UInt64', 1) AS a LEFT JOIN values('k UInt64, d Decimal32(2)', (1, 100000)) AS b ON a.k = b.k
    WHERE b.d * b.d != 0
    SETTINGS decimal_check_overflow = 0
);

DROP TABLE l;
DROP TABLE l_key;
DROP TABLE r;
DROP TABLE r_skip;
DROP TABLE r_offset;
DROP TABLE r_tz;
DROP TABLE r_lc;
DROP TABLE r_flag;
DROP TABLE r_nullable_key;
DROP TABLE b_raw;
DROP TABLE b_nullable;
