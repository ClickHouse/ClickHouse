-- https://github.com/ClickHouse/ClickHouse/issues/138543
-- An element of a Tuple, Array or Map constant is converted with its own type, so an Enum becomes its name.

SET enable_analyzer = 1;

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z')
SETTINGS optimize_redundant_comparisons = 0;

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z')
SETTINGS optimize_redundant_comparisons = 1;

SELECT count() FROM values('s Tuple(String, String)', ('z', 'a'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)'), 'a') AND s = ('z', 'a');

SELECT count() FROM values('s Array(String)', ['z'])
WHERE s = [CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')] AND s = ['z'];

SELECT count() FROM values('s Map(String, String)', map('z', 'z'))
WHERE s = map('z', CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = map('z', 'z');

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('a', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z');

-- A Date32 element outside the DateTime range does not match a wrapped timestamp.
SELECT count() FROM values('a Array(DateTime(''UTC''))', [toDateTime(63104, 'UTC')])
WHERE a IN [[toDate32('2106-02-08')]];

-- A timestamp that is not a midnight is not equal to a Date, also inside a composite.
SELECT [toDate('2020-01-01')] IN [[toDateTime('2020-01-01 01:00:00', 'UTC')]];

-- A Bool element is normalized to 1 even when the source element is a UInt8.
SELECT toUInt8(t.1), t.1 = true FROM values('t Tuple(Bool, UInt16)', (toUInt8(2), toUInt8(1)));

-- A Nullable tuple inside an array keeps its Enum element hint.
SELECT count() FROM values('s Array(Tuple(String))', [tuple('z')])
WHERE s = [toNullable(tuple(CAST('z' AS Enum8('z' = 1))))] AND s = [tuple('z')]
SETTINGS optimize_redundant_comparisons = 0;

-- A Bool element inside a nested container is normalized too.
SELECT toUInt8(t.1[1]), t.1[1] = true FROM values('t Tuple(Array(Bool), UInt16)', ([toUInt8(2)], toUInt8(1)));

-- A wrapped timestamp is not stored silently when the overflow behavior is `throw`.
CREATE TABLE t_wrapped_ts (a Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_wrapped_ts SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'throw'
VALUES ([toDate32('2106-02-08')]); -- { clientError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT count() FROM t_wrapped_ts;
DROP TABLE t_wrapped_ts;

-- A custom-named element type is not treated as `Bool` just because both have custom names.
SELECT toUInt8(t.1), t.1 = true FROM values('t Tuple(Bool, UInt16)', (CAST(2 AS SimpleAggregateFunction(max, UInt8)), toUInt8(1)));

-- A saturated Date32 element is stored as by `CAST`.
CREATE TABLE t_saturated_ts (a Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_saturated_ts SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'saturate'
VALUES ([toDate32('2106-02-08')]);
SELECT a FROM t_saturated_ts;
DROP TABLE t_saturated_ts;

-- A raw Bool byte is normalized on the direct VALUES path, also in a nested Array.
CREATE TABLE t_raw_bool (a Tuple(Bool, UInt16), b Tuple(Array(Bool), UInt16)) ENGINE = Memory;
INSERT INTO t_raw_bool SETTINGS input_format_values_deduce_templates_of_expressions = 0
VALUES ((reinterpret(toUInt8(2), 'Bool'), toUInt8(1)), ([reinterpret(toUInt8(2), 'Bool')], toUInt8(1)));
SELECT toUInt8(a.1), a.1 = true, toUInt8(b.1[1]), b.1[1] = true FROM t_raw_bool;
DROP TABLE t_raw_bool;

-- A Date32 whose midnight fits `DateTime` but whose day number does not is saturated as by `CAST`.
CREATE TABLE t_saturated_edge (a Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_saturated_edge SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'saturate'
VALUES ([toDate32('2106-02-07')]);
SELECT a FROM t_saturated_edge;
DROP TABLE t_saturated_edge;

-- A NULL replaced by the default under `input_format_null_as_default` stays the default.
CREATE TABLE t_null_default (a Array(DateTime('Asia/Tokyo'))) ENGINE = Memory;
INSERT INTO t_null_default SETTINGS input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1
VALUES ([CAST(NULL AS Nullable(Date))]);
SELECT toUInt32(a[1]) FROM t_null_default;
DROP TABLE t_null_default;

-- Non-null values keep their type hint under `input_format_null_as_default`.
CREATE TABLE t_hint_kept (d DateTime('UTC'), s String) ENGINE = Memory;
INSERT INTO t_hint_kept SETTINGS input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1
VALUES (toDate('2020-01-02'), CAST('z' AS Enum8('z' = 1)));
SELECT toUInt32(d), s FROM t_hint_kept;
DROP TABLE t_hint_kept;

-- A negative Date32 day number saturates to zero in any time zone.
CREATE TABLE t_saturated_west (a Array(DateTime('America/New_York'))) ENGINE = Memory;
INSERT INTO t_saturated_west SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'saturate'
VALUES ([toDate32('1969-12-31')]);
SELECT toUInt32(a[1]) FROM t_saturated_west;
DROP TABLE t_saturated_west;

-- A composite `IN` compares a `Date32` day in the session time zone, not in the time zone of the `DateTime`.
SET session_timezone = 'UTC';
SELECT [toDateTime('2020-01-02 09:00:00', 'Asia/Tokyo')] = [toDate32('2020-01-02')], [toDateTime('2020-01-02 09:00:00', 'Asia/Tokyo')] IN [[toDate32('2020-01-02')]];
SELECT [toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')] = [toDate32('2020-01-02')], [toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')] IN [[toDate32('2020-01-02')]];
SET session_timezone = '';

-- Day zero of a `Date32` is valid east of UTC under `throw`, as in `CAST`.
CREATE TABLE t_day_zero_east (a Array(DateTime('Asia/Tokyo'))) ENGINE = Memory;
INSERT INTO t_day_zero_east SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'throw'
VALUES ([toDate32('1970-01-01')]);
SELECT toUInt32(a[1]) FROM t_day_zero_east;
DROP TABLE t_day_zero_east;
-- Under `ignore` the negative midnight wraps, as in `CAST`.
SELECT toUInt32(a[1]), toUInt32(CAST(toDate32('1970-01-01') AS DateTime('Asia/Tokyo')))
FROM values('a Array(DateTime(''Asia/Tokyo''))', [toDate32('1970-01-01')])
SETTINGS date_time_overflow_behavior = 'ignore';
SELECT [toDate32('2020-01-02')] = [toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')], [toDate32('2020-01-02')] IN [[toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')]] SETTINGS session_timezone = 'UTC';
SELECT map('a', toDate32('2020-01-02')) = map('a', toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')), map('a', toDate32('2020-01-02')) IN (map('a', toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo'))) SETTINGS session_timezone = 'UTC';

-- A `DateTime64` before the epoch does not wrap into a `Date` when the overflow behavior is `throw` or `saturate`.
CREATE TABLE t_dt64_to_date (a Array(Date)) ENGINE = Memory;
INSERT INTO t_dt64_to_date SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'throw'
VALUES ([toDateTime64('1969-12-31 00:00:00', 3, 'UTC')]); -- { clientError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT count() FROM t_dt64_to_date;
INSERT INTO t_dt64_to_date SETTINGS input_format_values_deduce_templates_of_expressions = 0, date_time_overflow_behavior = 'saturate'
VALUES ([toDateTime64('1969-12-31 00:00:00', 3, 'UTC')]);
SELECT a FROM t_dt64_to_date;
DROP TABLE t_dt64_to_date;
