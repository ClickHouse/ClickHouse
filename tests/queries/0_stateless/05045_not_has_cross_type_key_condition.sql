-- Tags: no-random-settings, no-random-merge-tree-settings
-- no-random-settings, no-random-merge-tree-settings: EXPLAIN output may differ with random settings.

SET explain_query_plan_default = 'legacy';
SET optimize_rewrite_has_to_in = 0;

-- { echo }

-- `has` compares the array element with the key value as raw `Field`s, while the set index casts
-- the element to the key type. A `DateTime` stores seconds and a `Date` stores days, so
-- `has([toDateTime(...)], date_key)` is false at runtime, while the cast maps the element onto the
-- matching `Date`. No set atom must be built, or `notHas` would prune the day the element names.
DROP TABLE IF EXISTS test_not_has_date;
CREATE TABLE test_not_has_date (d Date) ENGINE = MergeTree
ORDER BY d
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_not_has_date VALUES ('2026-01-09'), ('2026-01-10'), ('2026-01-11');

SELECT count() FROM test_not_has_date WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], d);
SELECT count() FROM test_not_has_date WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], d) SETTINGS use_primary_key = 0;
SELECT count() FROM test_not_has_date WHERE has([toDateTime('2026-01-10 12:34:56', 'UTC')], d);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_date WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], d)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

-- The same element carried by a `Dynamic` array reaches the rule through the types the constant
-- column actually holds, so it is declined as well.
SELECT count() FROM test_not_has_date WHERE notHas(CAST([toDateTime('2026-01-10 12:34:56', 'UTC')], 'Array(Dynamic)'), d);
SELECT count() FROM test_not_has_date WHERE notHas(CAST([toDateTime('2026-01-10 12:34:56', 'UTC')], 'Array(Dynamic)'), d) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_date WHERE notHas(CAST([toDateTime('2026-01-10 12:34:56', 'UTC')], 'Array(Dynamic)'), d)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

-- An element of the exact key type keeps the exact set atom and prunes, both bare and inside
-- `Dynamic`.
SELECT count() FROM test_not_has_date WHERE notHas([toDate('2026-01-10')], d);
SELECT count() FROM test_not_has_date WHERE notHas([toDate('2026-01-10')], d) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_date WHERE notHas([toDate('2026-01-10')], d)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';
SELECT count() FROM test_not_has_date WHERE notHas(CAST([toDate('2026-01-10')], 'Array(Dynamic)'), d);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_date WHERE notHas(CAST([toDate('2026-01-10')], 'Array(Dynamic)'), d)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_not_has_date;

-- `IPv4` has its own `Field` encoding distinct from `UInt32`: the raw comparison is not even
-- defined and throws once the filter executes, while the cast would map the element onto the
-- numerically equal key value. No set atom must be built from such a pair.
DROP TABLE IF EXISTS test_not_has_uint32;
CREATE TABLE test_not_has_uint32 (x UInt32) ENGINE = MergeTree
ORDER BY x
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_not_has_uint32 VALUES (16909059), (16909060), (16909061);

SELECT count() FROM test_not_has_uint32 WHERE notHas([toIPv4('1.2.3.4')], x); -- { serverError BAD_TYPE_OF_FIELD }
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_uint32 WHERE notHas([toIPv4('1.2.3.4')], x)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

-- The reverse pair is declined for the same reason.
DROP TABLE IF EXISTS test_not_has_ipv4;
CREATE TABLE test_not_has_ipv4 (ip IPv4) ENGINE = MergeTree
ORDER BY ip
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_not_has_ipv4 VALUES ('1.2.3.3'), ('1.2.3.4'), ('1.2.3.5');

SELECT count() FROM test_not_has_ipv4 WHERE notHas([toUInt32(16909060)], ip); -- { serverError BAD_TYPE_OF_FIELD }
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_ipv4 WHERE notHas([toUInt32(16909060)], ip)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

-- An `IPv4` element against an `IPv4` key keeps the exact set atom.
SELECT count() FROM test_not_has_ipv4 WHERE notHas([toIPv4('1.2.3.4')], ip);
SELECT count() FROM test_not_has_ipv4 WHERE notHas([toIPv4('1.2.3.4')], ip) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_ipv4 WHERE notHas([toIPv4('1.2.3.4')], ip)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_not_has_uint32;
DROP TABLE test_not_has_ipv4;

-- A `DateTime64` element next to a `DateTime` key compares by value at runtime (the `Field` carries
-- the decimal scale), so the pair builds a set atom; an element whose cast into the key type is
-- lossy relaxes it (see below).
DROP TABLE IF EXISTS test_not_has_dt;
CREATE TABLE test_not_has_dt (t DateTime('UTC')) ENGINE = MergeTree
ORDER BY t
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_not_has_dt VALUES ('2026-01-10 12:34:55'), ('2026-01-10 12:34:56'), ('2026-01-10 12:34:57');

SELECT count() FROM test_not_has_dt WHERE notHas([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t);
SELECT count() FROM test_not_has_dt WHERE notHas([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_dt WHERE notHas([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

-- An element of the exact key type keeps the exact set atom.
SELECT count() FROM test_not_has_dt WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], t);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_dt WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_not_has_dt;

-- An exact `DateTime64` element prunes for `has` and `notHas` (the duplicated row is a single-value granule).
-- A subsecond element names no `DateTime` value: its cast truncates it, so the atom is relaxed and `notHas` keeps that granule.
DROP TABLE IF EXISTS test_has_dt_lossy;
CREATE TABLE test_has_dt_lossy (t DateTime('UTC')) ENGINE = MergeTree
ORDER BY t
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_has_dt_lossy VALUES ('2026-01-10 12:34:55'), ('2026-01-10 12:34:56'), ('2026-01-10 12:34:56'), ('2026-01-10 12:34:57');

SELECT count() FROM test_has_dt_lossy WHERE has([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_has_dt_lossy WHERE has([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';
SELECT count() FROM test_has_dt_lossy WHERE notHas([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t);
SELECT count() FROM test_has_dt_lossy WHERE notHas([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_has_dt_lossy WHERE notHas([toDateTime64('2026-01-10 12:34:56', 3, 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';
SELECT count() FROM test_has_dt_lossy WHERE notHas([toDateTime64('2026-01-10 12:34:56.5', 3, 'UTC')], t);
SELECT count() FROM test_has_dt_lossy WHERE notHas([toDateTime64('2026-01-10 12:34:56.5', 3, 'UTC')], t) SETTINGS use_primary_key = 0;
SELECT count() FROM test_has_dt_lossy WHERE has([toDateTime64('2026-01-10 12:34:56.5', 3, 'UTC')], t);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_has_dt_lossy WHERE notHas([toDateTime64('2026-01-10 12:34:56.5', 3, 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_has_dt_lossy;

-- The shape of issue #139877: `DateTime64(9)` constants against `toStartOfInterval` of a `DateTime` key
-- prune parts by the MinMax index and granules by the primary key.
DROP TABLE IF EXISTS test_has_dt_interval;
CREATE TABLE test_has_dt_interval (t DateTime('UTC')) ENGINE = MergeTree
PARTITION BY toDate(t) ORDER BY t
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_has_dt_interval SELECT toDateTime('2026-01-10 00:00:00', 'UTC') + toIntervalDay(intDiv(number, 4)) + toIntervalMinute((number % 4) * 10) FROM numbers(12);

SELECT count() FROM test_has_dt_interval WHERE has(arrayMap(x -> toDateTime64(x, 9, 'UTC'), ['2026-01-11 00:10:00', '2026-01-12 00:20:00']), toStartOfInterval(t, toIntervalMinute(10)));
SELECT count() FROM test_has_dt_interval WHERE has(materialize(arrayMap(x -> toDateTime64(x, 9, 'UTC'), ['2026-01-11 00:10:00', '2026-01-12 00:20:00'])), toStartOfInterval(t, toIntervalMinute(10)));
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_has_dt_interval WHERE has(arrayMap(x -> toDateTime64(x, 9, 'UTC'), ['2026-01-11 00:10:00', '2026-01-12 00:20:00']), toStartOfInterval(t, toIntervalMinute(10)))) WHERE explain LIKE '%Condition%' OR explain LIKE '%Parts:%/%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_has_dt_interval;

-- A `DateTime64(3)` key with `DateTime` elements: the cast into the key type keeps every value.
DROP TABLE IF EXISTS test_not_has_dt64;
CREATE TABLE test_not_has_dt64 (t DateTime64(3, 'UTC')) ENGINE = MergeTree
ORDER BY t
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_not_has_dt64 VALUES ('2026-01-10 12:34:55.000'), ('2026-01-10 12:34:56.000'), ('2026-01-10 12:34:56.500'), ('2026-01-10 12:34:57.000');

SELECT count() FROM test_not_has_dt64 WHERE has([toDateTime('2026-01-10 12:34:56', 'UTC')], t);
SELECT count() FROM test_not_has_dt64 WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], t);
SELECT count() FROM test_not_has_dt64 WHERE notHas([toDateTime('2026-01-10 12:34:56', 'UTC')], t) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_dt64 WHERE has([toDateTime('2026-01-10 12:34:56', 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_not_has_dt64;

-- The same rule holds when the key is a function of the column: a subsecond element still keeps every row.
DROP TABLE IF EXISTS test_has_dt_key_transform;
CREATE TABLE test_has_dt_key_transform (t DateTime('UTC')) ENGINE = MergeTree
ORDER BY toStartOfHour(t)
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_has_dt_key_transform VALUES ('2026-01-10 11:00:00'), ('2026-01-10 12:00:00'), ('2026-01-10 13:00:00');

SELECT count() FROM test_has_dt_key_transform WHERE notHas([toDateTime64('2026-01-10 12:00:00.5', 3, 'UTC')], t);
SELECT count() FROM test_has_dt_key_transform WHERE notHas([toDateTime64('2026-01-10 12:00:00.5', 3, 'UTC')], t) SETTINGS use_primary_key = 0;
SELECT count() FROM test_has_dt_key_transform WHERE has([toDateTime64('2026-01-10 12:00:00', 3, 'UTC')], t);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_has_dt_key_transform WHERE has([toDateTime64('2026-01-10 12:00:00', 3, 'UTC')], t)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

DROP TABLE test_has_dt_key_transform;

-- A `Date` key with `Date32` elements; an element outside the `Date` range matches nothing.
DROP TABLE IF EXISTS test_not_has_date_32;
CREATE TABLE test_not_has_date_32 (d Date) ENGINE = MergeTree
ORDER BY d
SETTINGS index_granularity = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO test_not_has_date_32 VALUES ('2026-01-09'), ('2026-01-10'), ('2026-01-11');

SELECT count() FROM test_not_has_date_32 WHERE has([toDate32('2026-01-10')], d);
SELECT count() FROM test_not_has_date_32 WHERE notHas([toDate32('2026-01-10')], d);
SELECT count() FROM test_not_has_date_32 WHERE notHas([toDate32('2026-01-10')], d) SETTINGS use_primary_key = 0;
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM test_not_has_date_32 WHERE has([toDate32('2026-01-10')], d)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';
SELECT count() FROM test_not_has_date_32 WHERE notHas([toDate32('1960-01-01'), toDate32('2200-01-01')], d);
SELECT count() FROM test_not_has_date_32 WHERE has([toDate32('1960-01-01'), toDate32('2200-01-01')], d);
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT d FROM test_not_has_date_32 WHERE notHas([toDate32('1960-01-01'), toDate32('2200-01-01')], d)) WHERE explain LIKE '%Condition%' OR explain LIKE '%Granules:%/%';

-- The cast keeps two lossy values on 26.11. Even a granule containing only one of those values must survive `notHas`.
INSERT INTO test_not_has_date_32 SELECT toDate(toDate32('1960-01-01')) FROM numbers(3);
INSERT INTO test_not_has_date_32 SELECT toDate(toDate32('2200-01-01')) FROM numbers(3);
SELECT count() FROM test_not_has_date_32 WHERE notHas([toDate32('1960-01-01'), toDate32('2200-01-01')], d);
SELECT count() FROM test_not_has_date_32 WHERE notHas([toDate32('1960-01-01'), toDate32('2200-01-01')], d) SETTINGS use_primary_key = 0;
DROP TABLE test_not_has_date_32;

-- Two `DateTime64` scales and `Time`/`Time64` build no set atom: `addSeconds` stores values outside the range
-- that their cast accepts, and each of these rows matches.
DROP TABLE IF EXISTS test_has_time_out_of_range;
DROP TABLE IF EXISTS test_has_time64_out_of_range;
DROP TABLE IF EXISTS test_has_dt64_out_of_range;
CREATE TABLE test_has_time_out_of_range (tm Time) ENGINE = MergeTree ORDER BY tm;
CREATE TABLE test_has_time64_out_of_range (tm Time64(0)) ENGINE = MergeTree ORDER BY tm;
CREATE TABLE test_has_dt64_out_of_range (t DateTime64(0, 'UTC')) ENGINE = MergeTree ORDER BY t;

INSERT INTO test_has_time_out_of_range SELECT addSeconds(toTime('00:00:00'), 4000000);
INSERT INTO test_has_time64_out_of_range SELECT addSeconds(toTime64('00:00:00', 0), 4000000);
INSERT INTO test_has_dt64_out_of_range SELECT addSeconds(toDateTime64('9999-12-31 23:59:59', 0, 'UTC'), 1);

SELECT count() FROM test_has_time_out_of_range WHERE has([addSeconds(toTime64('00:00:00', 3), 4000000)], tm);
SELECT count() FROM test_has_time64_out_of_range WHERE has([addSeconds(toTime64('00:00:00', 3), 4000000)], tm);
SELECT count() FROM test_has_dt64_out_of_range WHERE has([addSeconds(toDateTime64('9999-12-31 23:59:59', 3, 'UTC'), 1)], t);

DROP TABLE test_has_time_out_of_range;
DROP TABLE test_has_time64_out_of_range;
DROP TABLE test_has_dt64_out_of_range;
