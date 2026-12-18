-- https://github.com/ClickHouse/ClickHouse/issues/116931
-- https://github.com/ClickHouse/ClickHouse/issues/116935
-- https://github.com/ClickHouse/ClickHouse/issues/116828
-- https://github.com/ClickHouse/ClickHouse/issues/103686
-- `toString` of a date-time is not injective in a time zone with a UTC offset transition: in a
-- fall-back hour two distinct instants render to the same wall-clock string. `toFixedString` of a
-- `String` is not injective either: the value is NUL-padded, so 'a' and 'a\0' give the same
-- `FixedString(2)`. Every pair below prints the result at the default settings and then with the
-- optimization that trusted the claim disabled; the two must agree.

DROP TABLE IF EXISTS t_tz_fold;
CREATE TABLE t_tz_fold (dt DateTime('Europe/Amsterdam'), v UInt32) ENGINE = Memory;
-- 2018-10-28 in Amsterdam: 03:00 CEST falls back to 02:00 CET.
INSERT INTO t_tz_fold VALUES (1540686600, 2), (1540690200, 1);

SELECT 'ground truth';
SELECT toString(toDateTime(1540686600, 'Europe/Amsterdam')) = toString(toDateTime(1540690200, 'Europe/Amsterdam'));
SELECT toFixedString('a', 2) = toFixedString('a\0', 2);

SELECT 'uniq elimination';
SELECT uniqExact(toString(dt)) FROM t_tz_fold;
SELECT uniqExact(toString(dt)) FROM t_tz_fold SETTINGS optimize_injective_functions_inside_uniq = 0;

SELECT 'order by truncation';
SELECT toString(dt) AS s, max(v) AS m FROM t_tz_fold GROUP BY dt ORDER BY s, m DESC;
SELECT toString(dt) AS s, max(v) AS m FROM t_tz_fold GROUP BY dt ORDER BY s, m DESC SETTINGS optimize_truncate_order_by_after_group_by_keys = 0;

SELECT 'group by';
SELECT count() FROM (SELECT toString(dt) AS s FROM t_tz_fold GROUP BY s);
SELECT count() FROM (SELECT toString(dt) AS s FROM t_tz_fold GROUP BY s) SETTINGS optimize_injective_functions_in_group_by = 0;
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin(['a', 'a\0']) AS x) GROUP BY toFixedString(x, 2));
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin(['a', 'a\0']) AS x) GROUP BY toFixedString(x, 2)) SETTINGS optimize_injective_functions_in_group_by = 0;

-- CI may inject `optimize_injective_functions_in_limit_by = 0`, which would turn the pass off in both arms.
SET optimize_injective_functions_in_limit_by = 1;
SELECT 'limit by';
SELECT count() FROM (SELECT toString(dt) AS s, v FROM t_tz_fold ORDER BY v LIMIT 1 BY s);
SELECT count() FROM (SELECT toString(dt) AS s, v FROM t_tz_fold ORDER BY v LIMIT 1 BY s) SETTINGS optimize_injective_functions_in_limit_by = 0;
SELECT count() FROM (SELECT arrayJoin(['a', 'a\0']) AS x LIMIT 1 BY toFixedString(x, 2));
SELECT count() FROM (SELECT arrayJoin(['a', 'a\0']) AS x LIMIT 1 BY toFixedString(x, 2)) SETTINGS optimize_injective_functions_in_limit_by = 0;

SELECT 'independent window partitions';
DROP TABLE IF EXISTS t_window_fold;
CREATE TABLE t_window_fold (ts DateTime('America/New_York'), v UInt64) ENGINE = MergeTree ORDER BY tuple()
PARTITION BY intDiv(toUnixTimestamp(ts), 3600);
-- 1762061400 is 2025-11-02 01:30:00 EDT; 3600 s later is 01:30:00 EST - another hourly partition
-- with the same rendering.
INSERT INTO t_window_fold SELECT toDateTime(1762061400 + 3600 * intDiv(number, 100), 'America/New_York'), number FROM numbers(1600);

SELECT c FROM (SELECT DISTINCT toString(ts) AS s, count() OVER (PARTITION BY toString(ts)) AS c FROM t_window_fold) WHERE s = '2025-11-02 01:30:00' SETTINGS max_threads = 16;
SELECT c FROM (SELECT DISTINCT toString(ts) AS s, count() OVER (PARTITION BY toString(ts)) AS c FROM t_window_fold) WHERE s = '2025-11-02 01:30:00' SETTINGS max_threads = 16, allow_window_partitions_independently = 0;

DROP TABLE IF EXISTS t_window_pad;
CREATE TABLE t_window_pad (s String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY length(s);
INSERT INTO t_window_pad SELECT concat('k', repeat('\0', number % 16)) FROM numbers(1600);

SELECT DISTINCT count() OVER (PARTITION BY toFixedString(s, 16)) FROM t_window_pad SETTINGS max_threads = 16;
SELECT DISTINCT count() OVER (PARTITION BY toFixedString(s, 16)) FROM t_window_pad SETTINGS max_threads = 16, allow_window_partitions_independently = 0;

SELECT 'a fixed-offset time zone is still injective';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT uniqExact(toString(toDateTime(number, 'UTC'))) FROM numbers(2)) WHERE explain LIKE '%uniqExact%' AND explain NOT LIKE '%toString%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT uniqExact(toString(toDateTime(number, 'Europe/Amsterdam'))) FROM numbers(2)) WHERE explain LIKE '%toString%';

SELECT 'an explicit time zone argument';
-- The rendering zone comes from the second argument, so a fixed-offset `DateTime('UTC')` folds all
-- the same, and `toString(x, NULL)` maps every row onto `NULL`.
DROP TABLE IF EXISTS t_tz_arg;
CREATE TABLE t_tz_arg (dt DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_tz_arg VALUES (1540686600), (1540690200);
SELECT count() FROM (SELECT 1 FROM t_tz_arg GROUP BY toString(dt, 'Europe/Amsterdam'));
SELECT count() FROM (SELECT 1 FROM t_tz_arg GROUP BY toString(dt, 'Europe/Amsterdam')) SETTINGS optimize_injective_functions_in_group_by = 0;
SELECT count() FROM (SELECT 1 FROM t_tz_arg GROUP BY toString(dt, NULL));
SELECT count() FROM (SELECT 1 FROM t_tz_arg GROUP BY toString(dt, NULL)) SETTINGS optimize_injective_functions_in_group_by = 0;

SELECT 'an out-of-range Date32';
-- 2000000000 and 1999999999 are both out of the `Date32` range and are saturated to `9999-12-31`
-- when formatted. `RowBinary` is the way to get such day numbers into a column at all.
SELECT count() FROM (SELECT 1 FROM format(RowBinary, 'd Date32', unhex('00943577FF933577')) GROUP BY toString(d));
SELECT count() FROM (SELECT 1 FROM format(RowBinary, 'd Date32', unhex('00943577FF933577')) GROUP BY toString(d)) SETTINGS optimize_injective_functions_in_group_by = 0;
SELECT uniqExact(toString(d)) FROM format(RowBinary, 'd Date32', unhex('00943577FF933577'));
SELECT uniqExact(toString(d)) FROM format(RowBinary, 'd Date32', unhex('00943577FF933577')) SETTINGS optimize_injective_functions_inside_uniq = 0;

SELECT 'an out-of-range DateTime64, Time and Time64';
-- Each pair below renders to one string: `DateTime64` saturates outside `0000-01-01`..`9999-12-31`,
-- `Time` and `Time64` outside `-999:59:59`..`999:59:59`.
SELECT uniqExact(toString(d)) FROM format(RowBinary, 'd DateTime64(3, \'UTC\')', unhex('00C06E31D9100100001C9536D9100100')) SETTINGS optimize_injective_functions_inside_uniq = 1;
SELECT uniqExact(toString(d)) FROM format(RowBinary, 'd DateTime64(3, \'UTC\')', unhex('00C06E31D9100100001C9536D9100100')) SETTINGS optimize_injective_functions_inside_uniq = 0;
SELECT uniqExact(toString(t)) FROM format(RowBinary, 't Time', unhex('80EE360081EE3600')) SETTINGS optimize_injective_functions_inside_uniq = 1;
SELECT uniqExact(toString(t)) FROM format(RowBinary, 't Time', unhex('80EE360081EE3600')) SETTINGS optimize_injective_functions_inside_uniq = 0;
SELECT uniqExact(toString(t)) FROM format(RowBinary, 't Time64(0)', unhex('80EE36000000000081EE360000000000')) SETTINGS optimize_injective_functions_inside_uniq = 1;
SELECT uniqExact(toString(t)) FROM format(RowBinary, 't Time64(0)', unhex('80EE36000000000081EE360000000000')) SETTINGS optimize_injective_functions_inside_uniq = 0;

SELECT 'a too narrow target width still throws';
-- `toFixedString(FixedString(3), 2)` must not be eliminated: it has to raise the exception.
SELECT count() FROM (SELECT 1 FROM (SELECT materialize(toFixedString('abc', 3)) AS f) GROUP BY toFixedString(f, 2)); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT count() FROM (SELECT materialize(toFixedString('abc', 3)) AS f LIMIT 1 BY toFixedString(f, 2)); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT uniqExact(toFixedString(f, 2)) FROM (SELECT materialize(toFixedString('abc', 3)) AS f); -- { serverError TOO_LARGE_STRING_SIZE }
-- A fitting target width stays injective.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT uniqExact(toFixedString(materialize(toFixedString('abc', 3)), 4))) WHERE explain LIKE '%uniqExact%' AND explain NOT LIKE '%toFixedString%';

SELECT 'a width that is not an unsigned integer still throws';
-- The claim must not be made before the width is known to be unsigned: reading a negative width
-- wraps it around to a huge `UInt64`, and eliminating the call would turn a query that must fail
-- into one that succeeds.
SELECT count() FROM (SELECT 1 FROM (SELECT materialize(toFixedString('abc', 3)) AS f) GROUP BY toFixedString(f, -1)); -- { serverError ILLEGAL_COLUMN }
SELECT uniqExact(toFixedString(f, -1)) FROM (SELECT materialize(toFixedString('abc', 3)) AS f); -- { serverError ILLEGAL_COLUMN }
SELECT count() FROM (SELECT materialize(toFixedString('abc', 3)) AS f LIMIT 1 BY toFixedString(f, -1)); -- { serverError ILLEGAL_COLUMN }

SELECT 'a qualified JOIN key';
-- A right-hand key must be typed as the right-hand column: `l.dt` is a `UInt32` and would make
-- `toString` look injective, while the right-hand `DateTime` folds.
DROP TABLE IF EXISTS t_join_left;
DROP TABLE IF EXISTS t_join_right;
CREATE TABLE t_join_left (id UInt32, dt UInt32) ENGINE = Memory;
CREATE TABLE t_join_right (id UInt32, dt DateTime('Europe/Amsterdam')) ENGINE = Memory;
INSERT INTO t_join_left VALUES (1, 100), (2, 200);
INSERT INTO t_join_right VALUES (1, 1540686600), (2, 1540690200);
SELECT count() FROM (SELECT 1 FROM t_join_left INNER JOIN t_join_right ON t_join_left.id = t_join_right.id GROUP BY toString(t_join_right.dt));
SELECT count() FROM (SELECT 1 FROM t_join_left INNER JOIN t_join_right ON t_join_left.id = t_join_right.id GROUP BY toString(t_join_right.dt)) SETTINGS optimize_injective_functions_in_group_by = 0;
SELECT uniqExact(toString(t_join_right.dt)) FROM t_join_left INNER JOIN t_join_right ON t_join_left.id = t_join_right.id;
SELECT uniqExact(toString(t_join_right.dt)) FROM t_join_left INNER JOIN t_join_right ON t_join_left.id = t_join_right.id SETTINGS optimize_injective_functions_inside_uniq = 0;

DROP TABLE t_join_left;
DROP TABLE t_join_right;

SELECT 'an ARRAY JOIN alias that shadows a source column';
-- `ARRAY JOIN arr AS dt` is allowed when `dt` already is a source column. The identifier must be
-- typed as the array-joined element - a folding `DateTime` - and not as the source `UInt32` it
-- shadows.
DROP TABLE IF EXISTS t_array_join_shadow;
CREATE TABLE t_array_join_shadow (dt UInt32, arr Array(DateTime('Europe/Amsterdam'))) ENGINE = Memory;
INSERT INTO t_array_join_shadow VALUES (1, [1540686600, 1540690200]);
SELECT count() FROM (SELECT 1 FROM t_array_join_shadow ARRAY JOIN arr AS dt GROUP BY toString(dt));
SELECT count() FROM (SELECT 1 FROM t_array_join_shadow ARRAY JOIN arr AS dt GROUP BY toString(dt)) SETTINGS optimize_injective_functions_in_group_by = 0;
SELECT uniqExact(toString(dt)) FROM t_array_join_shadow ARRAY JOIN arr AS dt;
SELECT uniqExact(toString(dt)) FROM t_array_join_shadow ARRAY JOIN arr AS dt SETTINGS optimize_injective_functions_inside_uniq = 0;
-- The source column of the same name is unaffected when the `ARRAY JOIN` result is named otherwise.
SELECT count() FROM (SELECT 1 FROM t_array_join_shadow ARRAY JOIN arr AS elem GROUP BY toString(dt));
DROP TABLE t_array_join_shadow;

SELECT 'an ARRAY JOIN alias that shadows a sorting key column';
-- A bare `tenant = 'x'` constrains the array-joined element, not the source sorting key `tenant`, so
-- the stream is not ordered by `ts` alone.
DROP TABLE IF EXISTS t_array_join_order;
CREATE TABLE t_array_join_order (tenant String, ts UInt32, arr Array(String)) ENGINE = MergeTree ORDER BY (tenant, ts);
INSERT INTO t_array_join_order VALUES ('a', 2, ['x']), ('b', 1, ['x']);
SELECT ts FROM t_array_join_order ARRAY JOIN arr AS tenant WHERE tenant = 'x' ORDER BY ts;
DROP TABLE t_array_join_order;

SELECT 'distinct NaN payloads';
-- Every `NaN` is rendered as `nan`, while the raw floating-point keys are compared bitwise.
SELECT uniqExact(toString(x)) FROM (SELECT arrayJoin([reinterpretAsFloat64(toUInt64(0x7FF0000000000001)), reinterpretAsFloat64(toUInt64(0x7FF8000000000001))]) AS x);
SELECT uniqExact(toString(x)) FROM (SELECT arrayJoin([reinterpretAsFloat64(toUInt64(0x7FF0000000000001)), reinterpretAsFloat64(toUInt64(0x7FF8000000000001))]) AS x) SETTINGS optimize_injective_functions_inside_uniq = 0;
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin([reinterpretAsFloat64(toUInt64(0x7FF0000000000001)), reinterpretAsFloat64(toUInt64(0x7FF8000000000001))]) AS x) GROUP BY toString(x));
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin([reinterpretAsFloat64(toUInt64(0x7FF0000000000001)), reinterpretAsFloat64(toUInt64(0x7FF8000000000001))]) AS x) GROUP BY toString(x)) SETTINGS optimize_injective_functions_in_group_by = 0;
-- The same holds for the elements of a `QBit`.
SELECT uniqExact(toString(q)) FROM (SELECT CAST(arrayJoin([[reinterpretAsFloat32(toUInt32(2143289345))], [reinterpretAsFloat32(toUInt32(2143289346))]]), 'QBit(Float32, 1)') AS q) SETTINGS optimize_injective_functions_inside_uniq = 1;
SELECT uniqExact(toString(q)) FROM (SELECT CAST(arrayJoin([[reinterpretAsFloat32(toUInt32(2143289345))], [reinterpretAsFloat32(toUInt32(2143289346))]]), 'QBit(Float32, 1)') AS q) SETTINGS optimize_injective_functions_inside_uniq = 0;


SELECT 'coinciding boolean representations';
-- With equal `bool_true_representation` and `bool_false_representation` both values of a `Bool` render as the same string.
SELECT uniqExact(toString(b)) FROM (SELECT arrayJoin([false, true]) AS b) SETTINGS bool_true_representation = 'x', bool_false_representation = 'x';
SELECT uniqExact(toString(b)) FROM (SELECT arrayJoin([false, true]) AS b) SETTINGS bool_true_representation = 'x', bool_false_representation = 'x', optimize_injective_functions_inside_uniq = 0;
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin([false, true]) AS b) GROUP BY toString(b)) SETTINGS bool_true_representation = 'x', bool_false_representation = 'x';
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin([false, true]) AS b) GROUP BY toString(b)) SETTINGS bool_true_representation = 'x', bool_false_representation = 'x', optimize_injective_functions_in_group_by = 0;
SELECT count() FROM (SELECT b FROM (SELECT arrayJoin([false, true]) AS b) LIMIT 1 BY toString(b)) SETTINGS bool_true_representation = 'x', bool_false_representation = 'x';
-- Distinct representations stay injective.
SELECT count() FROM (SELECT 1 FROM (SELECT arrayJoin([false, true]) AS b) GROUP BY toString(b)) SETTINGS bool_true_representation = 'yes', bool_false_representation = 'no';

DROP TABLE t_tz_fold;
DROP TABLE t_window_fold;
DROP TABLE t_window_pad;
DROP TABLE t_tz_arg;
