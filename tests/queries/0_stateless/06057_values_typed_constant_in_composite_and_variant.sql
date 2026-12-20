-- A typed constant inside an `Array`, `Tuple` or `Map` element of type `Time` / `Time64`, or stored into a `Variant`,
-- by `values` or `INSERT ... VALUES` gets the value a plain column of that type gets.
-- https://github.com/ClickHouse/ClickHouse/issues/137228

SET session_timezone = 'UTC';

-- `Date` and `Date32` into `Time` and `Time64`: compared with the plain column of the same row, as the plain value itself
-- changes with https://github.com/ClickHouse/ClickHouse/pull/137227.
SELECT t = a[1], t = tup.1, t64 = tup.2, t64 = m['k'], t = aa[1][1], t = x.1, t = y[1].1, t = variantElement(v, 'Time'), t = variantElement(v32, 'Time')
FROM values('t Time, t64 Time64(3), a Array(Time), tup Tuple(Time, Time64(3)), m Map(String, Time64(3)), aa Array(Array(Time)), x Tuple(Time), y Array(Nullable(Tuple(Time))), v Variant(Time, Array(UInt8)), v32 Variant(Time, Array(UInt8))',
    (toDate('1970-01-02'), toDate32('1970-01-02'), [toDate('1970-01-02')], tuple(toDate('1970-01-02'), toDate32('1970-01-02')), map('k', toDate32('1970-01-02')), [[toDate('1970-01-02')]],
     CAST(tuple(toDate('1970-01-02')) AS Nullable(Tuple(Date))), [CAST(tuple(toDate('1970-01-02')) AS Nullable(Tuple(Date)))], toDate('1970-01-02'), toDate32('1970-01-02')));
SELECT t = variantElement(v, 'Array(Time)')[1], variantType(v) FROM values('t Time, v Variant(Array(Time), UInt8)', (toDate32('1970-01-02'), [toDate32('1970-01-02')]));

-- `DateTime` and `DateTime64` into `Time64`, and `Date` into a `DateTime` alternative: the value `CAST` gives.
SELECT a, b, m FROM values('a Array(Time64(3)), b Array(Time64(3)), m Map(String, Time64(3))',
    ([toDateTime64('1970-01-02 12:34:56.5', 3)], [toDateTime('1970-01-02 12:34:56')], map('k', toDateTime64('1970-01-02 12:34:56.5', 3))));
SELECT t, v, variantType(v), d, w, variantType(w), x, variantType(x)
FROM values('t Time64(3), v Variant(Time64(3), Array(UInt8)), d DateTime, w Variant(DateTime, Array(UInt8)), x Variant(Time64(3), Array(UInt8))',
    (toDateTime('1970-01-02 12:34:56'), toDateTime('1970-01-02 12:34:56'), toDate('1970-01-02'), toDate('1970-01-02'), toDateTime64('1970-01-02 12:34:56.5', 3)));
-- A value the plain column cannot hold is rejected, not stored in the alternative as a raw number.
SELECT * FROM values('d DateTime', toDate('2149-06-06')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM values('w Variant(DateTime, Array(UInt8))', toDate('2149-06-06')); -- { serverError ARGUMENT_OUT_OF_BOUND }
-- A `Variant` with a dynamic `Array(Dynamic)` alternative, and a `Date32` into a `DateTime` alternative.
SELECT v, variantType(v) FROM values('v Variant(Time64(3), Array(Dynamic))', toDateTime('1970-01-02 12:34:56'));
SELECT d, w, variantType(w) FROM values('d DateTime, w Variant(DateTime, Array(UInt8))', (toDate32('1970-01-02'), toDate32('1970-01-02')));
SELECT * FROM values('d DateTime', toDate32('1969-12-31')); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM values('w Variant(DateTime, Array(UInt8))', toDate32('1969-12-31')); -- { serverError ARGUMENT_OUT_OF_BOUND }
-- A selected alternative with a `Dynamic` element; and `values` reads a `Variant` or `Dynamic` constant as its active alternative.
SELECT t, v, variantType(v) FROM values('t Tuple(Time64(3), Dynamic), v Variant(Tuple(Time64(3), Dynamic), UInt8)', (tuple(toDateTime('1970-01-02 12:34:56'), 1), tuple(toDateTime('1970-01-02 12:34:56'), 1)));
SELECT t = a[1], t = d[1] FROM values('t Time64(3), a Array(Time64(3)), d Array(Time64(3))', (toDateTime('1970-01-02 12:34:56'), CAST([toDateTime('1970-01-02 12:34:56')] AS Variant(Array(DateTime), UInt8)), CAST([toDateTime('1970-01-02 12:34:56')] AS Dynamic)));
-- An element of its source's type (`Bool` equals `UInt8`) converts as before, and a source with a `Dynamic` element is no carrier.
SELECT x.2 = [true], toUInt8(x.2[1]), y.2.1 = true FROM values('x Tuple(Time, Array(Bool)), y Tuple(Time, Tuple(Bool))', (tuple(toDate('1970-01-02'), [2]), tuple(toDate('1970-01-02'), tuple(2))));
SELECT t, v, variantType(v) FROM values('t Tuple(Time64(3), UInt8), v Variant(Tuple(Time64(3), UInt8), UInt8)', (tuple(toDateTime('1970-01-02 12:34:56'), CAST(1 AS Dynamic)), tuple(toDateTime('1970-01-02 12:34:56'), CAST(1 AS Dynamic))));

DROP TABLE IF EXISTS t_typed_constant;
CREATE TABLE t_typed_constant (templates UInt8, t Time, a Array(Time), tup Tuple(Time, Time64(3)), m Map(String, Time64(3)), v Variant(Time, Array(UInt8)), w Variant(DateTime, Array(UInt8)), x Variant(Time64(3), Array(UInt8))) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_typed_constant VALUES (0, toDate('1970-01-02'), [toDate('1970-01-02')], tuple(toDate('1970-01-02'), toDate32('1970-01-02')), map('k', toDate32('1970-01-02')), toDate32('1970-01-02'), toDate('1970-01-02'), toDateTime('1970-01-02 12:34:56'));
SET input_format_values_deduce_templates_of_expressions = 1;
INSERT INTO t_typed_constant VALUES (1, toDate('1970-01-02'), [toDate('1970-01-02')], tuple(toDate('1970-01-02'), toDate32('1970-01-02')), map('k', toDate32('1970-01-02')), toDate32('1970-01-02'), toDate('1970-01-02'), toDateTime('1970-01-02 12:34:56'));
-- With templates, a column whose expression the template can cast is filled by `CAST`, so only the row without them is compared.
SELECT t = a[1], t = tup.1, t = CAST(m['k'] AS Time), t = variantElement(v, 'Time') FROM t_typed_constant WHERE templates = 0;
SELECT templates, w, variantType(w), x, variantType(x) FROM t_typed_constant ORDER BY templates;
DROP TABLE t_typed_constant;

-- `INSERT ... VALUES` stores a `Date32` in a `DateTime` alternative as in the plain `DateTime` column of the same row.
DROP TABLE IF EXISTS t_typed_constant_date32;
CREATE TABLE t_typed_constant_date32 (d DateTime, w Variant(DateTime, Array(UInt8))) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_typed_constant_date32 VALUES (toDate32('1970-01-02'), toDate32('1970-01-02')), (toDate32('1969-12-31'), toDate32('1969-12-31'));
SELECT d = variantElement(w, 'DateTime'), variantType(w) FROM t_typed_constant_date32 ORDER BY d;
DROP TABLE t_typed_constant_date32;

-- The same two in `INSERT ... VALUES`.
DROP TABLE IF EXISTS t_typed_constant_nested;
CREATE TABLE t_typed_constant_nested (x Tuple(Time, Array(Bool)), t Tuple(Time64(3), UInt8), v Variant(Tuple(Time64(3), UInt8), UInt8)) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_typed_constant_nested VALUES (tuple(toDate('1970-01-02'), [2]), tuple(toDateTime('1970-01-02 12:34:56'), CAST(1 AS Dynamic)), tuple(toDateTime('1970-01-02 12:34:56'), CAST(1 AS Dynamic)));
SELECT x.2 = [true], toUInt8(x.2[1]), t, v, variantType(v) FROM t_typed_constant_nested;
DROP TABLE t_typed_constant_nested;

-- With `input_format_null_as_default`, a NULL element gets the default of its element type, whatever its source type.
DROP TABLE IF EXISTS t_typed_constant_null;
CREATE TABLE t_typed_constant_null (n UInt8, t Time, a Array(Time64(3)), b Array(Time), tup Tuple(Time64(3), Time), m Map(String, Time64(3))) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1;
INSERT INTO t_typed_constant_null VALUES (1, toDate('1970-01-02'), [CAST(NULL AS Nullable(DateTime('Asia/Tokyo')))], [NULL, toDate('1970-01-02')],
    tuple(CAST(NULL AS Nullable(DateTime('Asia/Tokyo'))), CAST(NULL AS Nullable(Date32))), map('k', CAST(NULL AS Nullable(DateTime('Asia/Tokyo')))));
INSERT INTO t_typed_constant_null VALUES (2, toDate('1970-01-02'), [CAST(NULL AS Nullable(Date32))], [toDate('1970-01-02'), NULL],
    tuple(CAST(NULL AS Nullable(Date32)), CAST(NULL AS Nullable(DateTime('Asia/Tokyo')))), map('k', CAST(NULL AS Nullable(Date32))));
SELECT n, a, b[n], b[3 - n] = t, tup, m FROM t_typed_constant_null ORDER BY n;
DROP TABLE t_typed_constant_null;
