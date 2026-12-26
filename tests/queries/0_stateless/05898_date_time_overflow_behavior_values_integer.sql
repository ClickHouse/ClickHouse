-- An integer constant that the `values` table function or the `INSERT ... VALUES` expression fallback stores into
-- a `Date`, `Date32`, `DateTime` or `Time` column follows `date_time_overflow_behavior` in the `throw` and `saturate`
-- modes, like `CAST` of the same constant. The default `ignore` mode keeps rejecting it.

SET session_timezone = 'UTC';

SELECT '-- ignore: unchanged';
SET date_time_overflow_behavior = 'ignore';
SELECT c FROM values('c Date', 65536); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT c FROM values('c Date32', 999999999999); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT c FROM values('c DateTime', 4294967296); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM values('d Date, d32 Date32, dt DateTime', (65535, -719528, 4294967295));

SELECT '-- saturate: the same as CAST';
SET date_time_overflow_behavior = 'saturate';
SELECT c, c = CAST(65535 AS Date) FROM values('c Date', 65535);
SELECT c, c = CAST(65536 AS Date) FROM values('c Date', 65536);
SELECT c, c = CAST(99999999999 AS Date) FROM values('c Date', 99999999999);
SELECT c, c = CAST(-1 AS Date) FROM values('c Date', -1);
SELECT c, c = CAST(2932896 AS Date32) FROM values('c Date32', 2932896);
SELECT c, c = CAST(2932897 AS Date32) FROM values('c Date32', 2932897);
SELECT c, c = CAST(999999999999 AS Date32) FROM values('c Date32', 999999999999);
SELECT c, c = CAST(18446744073709551615 AS Date32) FROM values('c Date32', 18446744073709551615);
SELECT c, c = CAST(-719528 AS Date32) FROM values('c Date32', -719528);
SELECT c, c = CAST(-719529 AS Date32) FROM values('c Date32', -719529);
SELECT c, c = CAST(4294967295 AS DateTime) FROM values('c DateTime', 4294967295);
SELECT c, c = CAST(4294967296 AS DateTime) FROM values('c DateTime', 4294967296);
SELECT c, c = CAST(18446744073709551615 AS DateTime) FROM values('c DateTime', 18446744073709551615);
SELECT c, c = CAST(-1 AS DateTime) FROM values('c DateTime', -1);
SELECT toInt32(c), c = CAST(3599999 AS Time) FROM values('c Time', 3599999);
SELECT toInt32(c), c = CAST(3600000 AS Time) FROM values('c Time', 3600000);
SELECT toInt32(c), c = CAST(-3600000 AS Time) FROM values('c Time', -3600000);
SELECT c FROM values('c Nullable(Date)', 99999999999, NULL);
SELECT c FROM values('c Array(DateTime)', [1, 4294967296]);

SELECT '-- throw';
SET date_time_overflow_behavior = 'throw';
SELECT * FROM values('d Date, d32 Date32, dt DateTime', (65535, -719528, 4294967295));
SELECT toInt32(c) FROM values('c Time', -3599999, 3599999);
-- Not an overflow: a `Date` constant above the greatest day number is a unix timestamp, as in `CAST`.
SELECT c, c = CAST(65536 AS Date) FROM values('c Date', 65536);
SELECT c FROM values('c Date', 99999999999); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Date', -1); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Date32', 999999999999); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Date32', -719529); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c DateTime', 4294967296); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c DateTime', -1); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Time', 3600000); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Time', -3600000); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

SELECT '-- INSERT ... VALUES with an expression';
-- Without the templates the expression is evaluated to a constant and converted as a `Field`.
SET input_format_values_deduce_templates_of_expressions = 0;
CREATE TABLE t_overflow_values (d Date, d32 Date32, dt DateTime, t Time) ENGINE = Memory;
INSERT INTO t_overflow_values VALUES (99999999999 + 0, 0, 0, 0); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values VALUES (0, 999999999999 + 0, 0, 0); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values VALUES (0, 0, 4294967296 + 0, 0); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values VALUES (0, 0, 0, 3600000 + 0); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values VALUES (1 + 0, 1 + 0, 1 + 0, 1 + 0);
SET date_time_overflow_behavior = 'saturate';
INSERT INTO t_overflow_values VALUES (99999999999 + 0, 999999999999 + 0, 4294967296 + 0, 3600000 + 0);
INSERT INTO t_overflow_values VALUES (-1 + 0, -999999999999 + 0, -1 + 0, -3600000 + 0);
SELECT d, d32, dt, toInt32(t) FROM t_overflow_values ORDER BY ALL;
DROP TABLE t_overflow_values;

SELECT '-- an exact constant is never clamped';
SELECT toDateTime(4294967295) IN (4294967296), toDate(65535) IN (99999999999), toDate32('9999-12-31') IN (999999999999);

SELECT '-- a typed temporal constant is not a raw integer';
SET date_time_overflow_behavior = 'saturate';
SELECT c, c = CAST(toDate32('2200-01-01') AS Date) FROM values('c Date', toDate32('2200-01-01'));
SELECT c, c = CAST(toDate32('1900-01-01') AS Date) FROM values('c Date', toDate32('1900-01-01'));
SELECT c, c = CAST(toDate32('2000-01-01') AS Date) FROM values('c Date', toDate32('2000-01-01'));
SELECT c, c = CAST(toDateTime('2026-01-02 12:34:56', 'UTC') AS Time) FROM values('c Time', toDateTime('2026-01-02 12:34:56', 'UTC'));
SELECT c, c = CAST(toDateTime('2026-01-02 12:34:56', 'Asia/Tokyo') AS Time) FROM values('c Time', toDateTime('2026-01-02 12:34:56', 'Asia/Tokyo'));
SELECT c, c = CAST(toDateTime('2026-01-02 12:34:56', 'UTC') AS Date32) FROM values('c Date32', toDateTime('2026-01-02 12:34:56', 'UTC'));
SELECT c, c = CAST(toDate32('2026-01-02') AS DateTime) FROM values('c DateTime', toDate32('2026-01-02'));
SET date_time_overflow_behavior = 'throw';
SELECT c FROM values('c Date', toDate32('2200-01-01')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Date', toDate32('1900-01-01')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT c FROM values('c Date', toDate32('2000-01-01'));
SELECT c FROM values('c Time', toDateTime('2026-01-02 12:34:56', 'UTC'));
SET date_time_overflow_behavior = 'ignore';
SELECT c FROM values('c Date', toDate32('2200-01-01')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT c FROM values('c Time', toDateTime('2026-01-02 12:34:56', 'UTC'));

SELECT '-- a typed temporal constant in INSERT ... VALUES with an expression';
CREATE TABLE t_overflow_values_typed (d Date, t Time) ENGINE = Memory;
SET date_time_overflow_behavior = 'throw';
INSERT INTO t_overflow_values_typed VALUES (toDate32('2200-01-01'), 0); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values_typed VALUES (toDate32('2000-01-01'), toDateTime('2026-01-02 12:34:56', 'UTC'));
SET date_time_overflow_behavior = 'saturate';
INSERT INTO t_overflow_values_typed VALUES (toDate32('2200-01-01'), toDateTime('2026-01-02 01:02:03', 'UTC'));
SELECT d, t FROM t_overflow_values_typed ORDER BY ALL;
DROP TABLE t_overflow_values_typed;

SELECT '-- a typed temporal element of an Array, a Tuple or a Map is not a raw integer either';
SET input_format_values_deduce_templates_of_expressions = 1;
SET date_time_overflow_behavior = 'saturate';
SELECT arr, arr = CAST([toDate32('2200-01-01')] AS Array(Date)) FROM values('arr Array(Date)', [toDate32('2200-01-01')]);
SELECT arr, arr = CAST([toDateTime('2026-01-02 12:34:56', 'UTC')] AS Array(Time)) FROM values('arr Array(Time)', [toDateTime('2026-01-02 12:34:56', 'UTC')]);
SELECT tup FROM values('x UInt8, tup Tuple(Date, Time)', (1, (toDate32('2200-01-01'), toDateTime('2026-01-02 12:34:56', 'UTC'))));
SELECT m FROM values('m Map(Date, Time)', map(toDate32('2200-01-01'), toDateTime('2026-01-02 12:34:56', 'UTC')));
SET input_format_values_deduce_templates_of_expressions = 0;
SET date_time_overflow_behavior = 'throw';
CREATE TABLE t_overflow_values_nested (arr Array(Date)) ENGINE = Memory;
INSERT INTO t_overflow_values_nested VALUES ([toDate32('2200-01-01')]); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values_nested VALUES ([toDate32('2000-01-01')]);
SELECT * FROM t_overflow_values_nested;
DROP TABLE t_overflow_values_nested;

SELECT '-- a typed element converted to a narrower temporal type follows the setting like CAST';
SET date_time_overflow_behavior = 'throw';
SELECT a FROM values('a Array(DateTime(''UTC''))', [toDate32('2200-01-01')]); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT a FROM values('a Array(DateTime(''UTC''))', [toDate('2149-01-01')]); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT a FROM values('a Array(Date)', [toDateTime64('2200-01-01', 0, 'UTC')]); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT a FROM values('a DateTime(''UTC'')', toDate32('2200-01-01')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT t FROM values('t Tuple(DateTime(''UTC''), Date)', (toDate32('2000-01-01'), toDateTime64('2000-01-01', 0, 'UTC')));
SET date_time_overflow_behavior = 'saturate';
SELECT a, a = CAST([toDate32('2200-01-01'), toDate32('1900-01-01')] AS Array(DateTime('UTC')))
FROM values('a Array(DateTime(''UTC''))', [toDate32('2200-01-01'), toDate32('1900-01-01')]);
SELECT a, a = CAST([toDateTime64('2200-01-01', 0, 'UTC')] AS Array(Date)) FROM values('a Array(Date)', [toDateTime64('2200-01-01', 0, 'UTC')]);
SELECT m FROM values('m Map(String, DateTime(''UTC''))', map('k', toDate32('2200-01-01')));
SELECT a FROM values('a DateTime(''UTC'')', toDate32('2200-01-01'));
CREATE TABLE t_overflow_values_nested_dt (arr Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_overflow_values_nested_dt VALUES ([toDate32('2200-01-01')]);
SELECT * FROM t_overflow_values_nested_dt;
DROP TABLE t_overflow_values_nested_dt;

SELECT '-- an integer carried by Variant or Dynamic follows the setting like CAST';
SET input_format_values_deduce_templates_of_expressions = 0;
SET date_time_overflow_behavior = 'throw';
CREATE TABLE t_overflow_values_dynamic (a Time) ENGINE = Memory;
-- `INSERT ... VALUES` keeps the evaluated column, so it knows the active alternative of `Dynamic` and follows the
-- setting like `CAST`, the same as a scalar `values` constant.
INSERT INTO t_overflow_values_dynamic SETTINGS input_format_null_as_default = 0 VALUES (CAST(toInt64(4000000) AS Dynamic)); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values_dynamic VALUES (CAST(toInt64(4000000) AS Variant(Int64, String))); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values_dynamic VALUES (CAST(toInt64(100) AS Dynamic));
SELECT toInt32(a) FROM t_overflow_values_dynamic;
DROP TABLE t_overflow_values_dynamic;
SELECT a FROM values('a Array(Time)', [CAST(toInt64(4000000) AS Variant(Int64, String))]); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SET date_time_overflow_behavior = 'saturate';
SELECT arrayMap(x -> toInt32(x), a), a = CAST([CAST(toInt64(4000000) AS Variant(Int64, String))] AS Array(Time))
FROM values('a Array(Time)', [CAST(toInt64(4000000) AS Variant(Int64, String))]);
-- `values` converts the elements from the evaluated column, so it knows the active alternative of `Dynamic` too.
SELECT arrayMap(x -> toInt32(x), a), a = CAST([CAST(toInt64(4000000) AS Dynamic)] AS Array(Time)) FROM values('a Array(Time)', [CAST(toInt64(4000000) AS Dynamic)]);
SELECT arrayMap(x -> toInt32(x), a) FROM values('a Array(Time)', [CAST(toInt64(100) AS Dynamic)]);
-- The integer of a `Date32` in `Dynamic` is its day number, not a unix timestamp: it must not become 1970-01-01.
SELECT a, a = CAST([CAST(toDate32('2200-01-01') AS Dynamic)] AS Array(Date)) FROM values('a Array(Date)', [CAST(toDate32('2200-01-01') AS Dynamic)]);
CREATE TABLE t_overflow_values_dynamic_date (a Date) ENGINE = Memory;
INSERT INTO t_overflow_values_dynamic_date SETTINGS input_format_null_as_default = 0 VALUES (CAST(toDate32('2200-01-01') AS Dynamic));
INSERT INTO t_overflow_values_dynamic_date VALUES (CAST(toDate32('2000-01-01') AS Dynamic));
SELECT a FROM t_overflow_values_dynamic_date ORDER BY a;
DROP TABLE t_overflow_values_dynamic_date;
-- A scalar `values` constant knows its active alternative and follows the setting like `CAST`.
SELECT a, a = CAST(toDate32('2200-01-01') AS Date) FROM values('a Date', CAST(toDate32('2200-01-01') AS Dynamic));
-- An in-range `Date32` of `Dynamic` / `Variant` is not reinterpreted either: the day number of `2000-01-01` is not
-- stored as a `DateTime` in 1970, it is converted from its own type like `CAST`.
SET date_time_overflow_behavior = 'throw';
SELECT a, a = CAST([CAST(toDate32('2000-01-01') AS Dynamic)] AS Array(DateTime)) FROM values('a Array(DateTime)', [CAST(toDate32('2000-01-01') AS Dynamic)]);
SELECT a, a = CAST([CAST(toDate32('2000-01-01') AS Variant(Date32, Int64))] AS Array(DateTime)) FROM values('a Array(DateTime)', [CAST(toDate32('2000-01-01') AS Variant(Date32, Int64))]);
CREATE TABLE t_overflow_values_dynamic_dt (a DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_overflow_values_dynamic_dt SETTINGS input_format_null_as_default = 0 VALUES (CAST(toDate32('2000-01-01') AS Dynamic));
SELECT count() FROM t_overflow_values_dynamic_dt;
DROP TABLE t_overflow_values_dynamic_dt;
-- The elements of a composite wrapped in `Variant` / `Dynamic` have no known type for `values`, but `INSERT ... VALUES`
-- converts them from the active alternative of the evaluated column, like `CAST`.
CREATE TABLE t_overflow_values_variant_array (a Array(Date)) ENGINE = Memory;
INSERT INTO t_overflow_values_variant_array SETTINGS input_format_null_as_default = 0 VALUES (CAST([toDate32('2200-01-01')] AS Variant(Array(Date32), String))); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO t_overflow_values_variant_array VALUES (CAST([toDate32('2000-01-01')] AS Variant(Array(Date32), String)));
SELECT * FROM t_overflow_values_variant_array;
DROP TABLE t_overflow_values_variant_array;
SELECT a FROM values('a Array(Array(Date))', [CAST([toDate32('2200-01-01')] AS Dynamic)]); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SET date_time_overflow_behavior = 'saturate';
SELECT a FROM values('a Array(Array(Date))', [CAST([toDate32('2200-01-01')] AS Dynamic)]);

SELECT '-- under the default ignore, a Date32 element outside the DateTime range is rejected, not wrapped';
SET date_time_overflow_behavior = 'ignore';
SELECT a FROM values('a Array(DateTime(''UTC''))', [toDate32('2200-01-01')]); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT a FROM values('a Array(DateTime(''UTC''))', [toDate32('1900-01-01')]); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT a FROM values('a Array(DateTime(''UTC''))', [toDate('2149-01-01')]); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT a FROM values('a DateTime(''UTC'')', toDate32('2200-01-01')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT a, t FROM values('a Array(DateTime(''UTC'')), t Tuple(DateTime(''UTC''))', ([toDate32('2000-01-01')], tuple(toDate('2000-01-01'))));
CREATE TABLE t_overflow_values_nested_ignore (arr Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_overflow_values_nested_ignore SETTINGS input_format_null_as_default = 0 VALUES ([toDate32('2200-01-01')]); -- { error ARGUMENT_OUT_OF_BOUND }
INSERT INTO t_overflow_values_nested_ignore VALUES ([toDate32('2000-01-01')]);
SELECT * FROM t_overflow_values_nested_ignore;
DROP TABLE t_overflow_values_nested_ignore;

-- A `UInt8` element stored into a `Bool` element is normalized to 0 or 1 like `CAST`, also when the element gets
-- its source element type as the hint.
SET date_time_overflow_behavior = 'ignore';
SELECT toUInt8(t.1), t.1 = true FROM values('t Tuple(Bool, UInt16)', tuple(toUInt8(2), toUInt8(1)));
SELECT toUInt8(a[1].1), a[1].1 = true FROM values('a Array(Tuple(Bool, UInt16))', [tuple(toUInt8(2), toUInt8(1))]);
SET date_time_overflow_behavior = 'saturate';
SELECT toUInt8(m['k'].1), m['k'].1 = true FROM values('m Map(String, Tuple(Bool, UInt8))', map('k', tuple(toUInt8(3), toUInt8(1))));
SET input_format_values_deduce_templates_of_expressions = 0;
DROP TABLE IF EXISTS t_bool_hint;
CREATE TABLE t_bool_hint (a Tuple(Bool, UInt16)) ENGINE = Memory;
INSERT INTO t_bool_hint VALUES (tuple(toUInt8(2), toUInt8(1)));
SELECT toUInt8(a.1), a.1 = true FROM t_bool_hint;
DROP TABLE t_bool_hint;

-- A non-Null `Nullable(Tuple(...))` source has fully known element types: its integer element follows
-- `date_time_overflow_behavior` like a plain `Tuple`, instead of becoming a default tuple.
SET input_format_values_deduce_templates_of_expressions = 0;
SET input_format_null_as_default = 1;
DROP TABLE IF EXISTS t_nullable_tuple_overflow;
CREATE TABLE t_nullable_tuple_overflow (a Tuple(Time)) ENGINE = Memory;
SET date_time_overflow_behavior = 'saturate';
INSERT INTO t_nullable_tuple_overflow VALUES (toNullable(tuple(toInt64(4000000))));
INSERT INTO t_nullable_tuple_overflow VALUES (tuple(toInt64(4000000)));
SELECT toInt32(a.1) FROM t_nullable_tuple_overflow;
SET date_time_overflow_behavior = 'throw';
INSERT INTO t_nullable_tuple_overflow VALUES (toNullable(tuple(toInt64(4000000)))); -- { error VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
DROP TABLE t_nullable_tuple_overflow;

-- With `input_format_null_as_default`, a nested NULL element is replaced with the default of its target type before
-- the conversion, so it is no longer a value of its source type and must not be read with it as the hint.
SET input_format_values_deduce_templates_of_expressions = 0;
SET input_format_null_as_default = 1;
SET date_time_overflow_behavior = 'ignore';
DROP TABLE IF EXISTS t_null_hint;
CREATE TABLE t_null_hint (a Tuple(Time), b Array(Date), m Map(String, Date), n Array(Tuple(Time, Date)), d Tuple(x Date, y Dynamic)) ENGINE = Memory;
INSERT INTO t_null_hint VALUES (
    tuple(CAST(NULL AS Nullable(DateTime('Asia/Tokyo')))),
    [CAST(NULL AS Nullable(DateTime64(3))), toDateTime64('2020-01-02 00:00:00', 3, 'UTC')],
    map('a', CAST(NULL AS Nullable(DateTime64(3))), 'b', toDateTime64('2020-01-02 00:00:00', 3, 'UTC')),
    [tuple(CAST(NULL AS Nullable(DateTime('Asia/Tokyo'))), toDate32('2020-01-02')), tuple(toDateTime('1970-01-01 01:00:00', 'Asia/Tokyo'), CAST(NULL AS Nullable(Date32)))],
    tuple(CAST(NULL AS Nullable(DateTime64(3))), toDateTime64('2020-01-02 00:00:00', 3, 'UTC')));
SELECT toInt32(a.1), b, m, n, d, dynamicType(d.y) FROM t_null_hint;
DROP TABLE t_null_hint;

-- A NULL element of `Dynamic` stays NULL (its default), so the other elements keep their source type.
SET input_format_values_deduce_templates_of_expressions = 0;
SET input_format_null_as_default = 1;
DROP TABLE IF EXISTS t_null_dynamic;
CREATE TABLE t_null_dynamic (a Array(Dynamic), m Map(String, Dynamic)) ENGINE = Memory;
INSERT INTO t_null_dynamic VALUES (
    [CAST(NULL AS Nullable(DateTime64(3))), toDateTime64('2020-01-02 00:00:00', 3, 'UTC')],
    map('a', CAST(NULL AS Nullable(DateTime64(3))), 'b', toDateTime64('2020-01-02 00:00:00', 3, 'UTC')));
SELECT dynamicType(a[2]), a[2], dynamicType(m['b']), m['b'] FROM t_null_dynamic;
DROP TABLE t_null_dynamic;

-- A replaced NULL in a tuple of an `Array` / `Map` does not change the source type of a `Dynamic` neighbour either.
DROP TABLE IF EXISTS t_null_tuple_dynamic;
CREATE TABLE t_null_tuple_dynamic (a Array(Tuple(x UInt8, y Dynamic)), m Map(String, Tuple(x UInt8, y Dynamic))) ENGINE = Memory;
INSERT INTO t_null_tuple_dynamic VALUES (
    [tuple(CAST(NULL AS Nullable(UInt8)), toDateTime64('2020-01-02 00:00:00', 3, 'UTC')), tuple(toNullable(toUInt8(5)), toDateTime64('2020-01-03 00:00:00', 3, 'UTC'))],
    map('a', tuple(CAST(NULL AS Nullable(UInt8)), toDateTime64('2020-01-02 00:00:00', 3, 'UTC'))));
SELECT a.x, dynamicType(a[1].y), a[1].y, dynamicType(a[2].y), a[2].y, m['a'].x, dynamicType(m['a'].y), m['a'].y FROM t_null_tuple_dynamic;
DROP TABLE t_null_tuple_dynamic;

-- The same for non-NULL `Nullable(Tuple)` elements: their common parts with a replaced element keep the source type.
DROP TABLE IF EXISTS t_null_nullable_tuple_dynamic;
CREATE TABLE t_null_nullable_tuple_dynamic (a Array(Tuple(x UInt8, y Dynamic)), m Map(String, Tuple(x UInt8, y Dynamic))) ENGINE = Memory;
INSERT INTO t_null_nullable_tuple_dynamic VALUES (
    [toNullable(tuple(CAST(NULL AS Nullable(UInt8)), toDateTime64('2020-01-02', 3, 'UTC'))), toNullable(tuple(toNullable(toUInt8(5)), toDateTime64('2020-01-03', 3, 'UTC')))],
    map('a', toNullable(tuple(CAST(NULL AS Nullable(UInt8)), toDateTime64('2020-01-02', 3, 'UTC'))), 'b', toNullable(tuple(toNullable(toUInt8(5)), toDateTime64('2020-01-03', 3, 'UTC')))));
SELECT a.x, dynamicType(a[1].y), a[1].y, dynamicType(a[2].y), a[2].y, m['a'].x, m['b'].x, dynamicType(m['b'].y), m['b'].y FROM t_null_nullable_tuple_dynamic;
DROP TABLE t_null_nullable_tuple_dynamic;

-- A replaced NULL tuple keeps the source type for the parts of its default that are NULL, so a `Dynamic` neighbour
-- keeps its source type too.
DROP TABLE IF EXISTS t_null_whole_tuple_dynamic;
CREATE TABLE t_null_whole_tuple_dynamic (a Array(Tuple(d Dynamic)), m Map(String, Tuple(d Dynamic))) ENGINE = Memory;
INSERT INTO t_null_whole_tuple_dynamic VALUES (
    [CAST(NULL AS Nullable(Tuple(Nullable(DateTime64(3, 'UTC'))))), toNullable(tuple(toDateTime64('2020-01-03', 3, 'UTC')))],
    map('a', CAST(NULL AS Nullable(Tuple(Nullable(DateTime64(3, 'UTC'))))), 'b', toNullable(tuple(toDateTime64('2020-01-03', 3, 'UTC')))));
SELECT a[1], dynamicType(a[2].d), a[2].d, m['a'], dynamicType(m['b'].d), m['b'].d FROM t_null_whole_tuple_dynamic;
DROP TABLE t_null_whole_tuple_dynamic;

-- A replaced NULL named tuple is laid out like its source, so the members of a non-NULL neighbour are not swapped.
DROP TABLE IF EXISTS t_null_named_tuple_order;
CREATE TABLE t_null_named_tuple_order (a Array(Tuple(x Dynamic, y Dynamic))) ENGINE = Memory;
INSERT INTO t_null_named_tuple_order VALUES (
    [CAST(NULL AS Nullable(Tuple(y Nullable(UInt8), x Nullable(UInt8)))),
     CAST(tuple(toUInt8(5), toUInt8(7)) AS Nullable(Tuple(y Nullable(UInt8), x Nullable(UInt8))))]);
SELECT a[1], a[2].x, a[2].y FROM t_null_named_tuple_order;
DROP TABLE t_null_named_tuple_order;

-- A NULL tuple carried by a `Variant` cannot be merged with its neighbours without converting them to `Dynamic`, so
-- the source type of the composite is kept, and the `Dynamic` neighbour keeps its source type.
DROP TABLE IF EXISTS t_null_variant_tuple_dynamic;
CREATE TABLE t_null_variant_tuple_dynamic (a Array(Tuple(d Dynamic)), m Map(String, Tuple(d Dynamic))) ENGINE = Memory;
INSERT INTO t_null_variant_tuple_dynamic VALUES (
    [CAST(NULL AS Variant(String, Tuple(Nullable(DateTime64(3, 'UTC'))))),
     CAST(tuple(toNullable(toDateTime64('2020-01-03', 3, 'UTC'))) AS Variant(String, Tuple(Nullable(DateTime64(3, 'UTC')))))],
    map('a', CAST(NULL AS Variant(String, Tuple(Nullable(DateTime64(3, 'UTC'))))),
        'b', CAST(tuple(toNullable(toDateTime64('2020-01-03', 3, 'UTC'))) AS Variant(String, Tuple(Nullable(DateTime64(3, 'UTC')))))));
SELECT dynamicType(a[2].d), a[2].d, dynamicType(m['b'].d), m['b'].d FROM t_null_variant_tuple_dynamic;
DROP TABLE t_null_variant_tuple_dynamic;

-- The default of a replaced NULL named tuple is laid out by position, like the conversion afterwards, so the members
-- with differently ordered names in the source do not get each other's defaults.
DROP TABLE IF EXISTS t_null_named_tuple_reordered;
CREATE TABLE t_null_named_tuple_reordered (a Array(Tuple(x Int64, y Enum8('neg' = -1, 'zero' = 0))), b Array(Tuple(x UInt64, y String))) ENGINE = Memory;
INSERT INTO t_null_named_tuple_reordered VALUES (
    [CAST(NULL AS Nullable(Tuple(y Enum8('neg' = -1, 'zero' = 0), x Int64)))],
    [CAST(NULL AS Nullable(Tuple(y String, x UInt64)))]);
SELECT a[1].x, a[1].y, b[1].x, b[1].y FROM t_null_named_tuple_reordered;
DROP TABLE t_null_named_tuple_reordered;

-- A `Bool` element holding another byte than 0 or 1 is normalized, also when another element needs a conversion.
SET input_format_null_as_default = 0;
DROP TABLE IF EXISTS t_bool_normalized;
CREATE TABLE t_bool_normalized (a Tuple(Bool, UInt16), b Array(Tuple(Bool, UInt16))) ENGINE = Memory;
INSERT INTO t_bool_normalized VALUES (tuple(reinterpret(toUInt8(2), 'Bool'), toUInt8(1)), [tuple(reinterpret(toUInt8(2), 'Bool'), toUInt8(1))]);
SELECT toUInt8(a.1), a.1 = true, toUInt8(b[1].1), b[1].1 = true FROM t_bool_normalized;
DROP TABLE t_bool_normalized;

-- When the outer hints cannot be merged, the inner elements that were already converted to their merged types are
-- restored: the value is processed again keeping the source type, so the `Decimal` is not misread with its source scale.
SET input_format_null_as_default = 1;
DROP TABLE IF EXISTS t_null_failed_outer_merge;
CREATE TABLE t_null_failed_outer_merge (a Array(Tuple(x Array(Decimal64(1)), y Tuple(d Dynamic)))) ENGINE = Memory;
INSERT INTO t_null_failed_outer_merge VALUES (
    [tuple([CAST(NULL AS Nullable(Decimal64(3))), toDecimal64('1.234', 3)], CAST(NULL AS Variant(String, Tuple(Nullable(UInt8))))),
     tuple(CAST([] AS Array(Nullable(Decimal64(3)))), CAST(tuple(toNullable(toUInt8(1))) AS Variant(String, Tuple(Nullable(UInt8)))))]);
SELECT a[1].x, a[2].y.d FROM t_null_failed_outer_merge;
DROP TABLE t_null_failed_outer_merge;
