-- Accurate casts of dates, times and intervals into integers check the value as for the number the type stores.

-- { echoOn }

SELECT accurateCast(toDate('2025-01-01'), 'UInt8'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCastOrNull(toDate32('1969-01-01'), 'UInt16'), accurateCastOrNull(toDateTime('2025-01-01 00:00:00', 'UTC'), 'UInt16'), accurateCastOrNull(toTime('10:00:00'), 'UInt8');

SELECT accurateCastOrNull(toDate('1970-01-01') + 255, 'UInt8'), accurateCastOrNull(toDate('1970-01-01') + 256, 'UInt8');
SELECT accurateCastOrNull(toDate32('1969-12-31'), 'UInt16'), accurateCastOrNull(toDate32('1969-12-31'), 'Int16');
SELECT accurateCastOrNull(toDateTime(65535, 'UTC'), 'UInt16'), accurateCastOrNull(toDateTime(65536, 'UTC'), 'UInt16');
SELECT accurateCastOrNull(toTime(127), 'Int8'), accurateCastOrNull(toTime(128), 'Int8'), accurateCastOrNull(toTime(-1), 'UInt8');
SELECT accurateCastOrNull(toIntervalSecond(255), 'UInt8'), accurateCastOrNull(toIntervalSecond(256), 'UInt8');
SELECT accurateCastOrNull(toIntervalSecond(-1), 'UInt8'), accurateCastOrNull(toIntervalSecond(-1), 'Int8'), accurateCastOrNull(toIntervalDay(300), 'UInt8');
SELECT accurateCastOrNull(toDate32('2299-12-31'), 'Int16'), accurateCastOrNull(toDate32('2299-12-31'), 'Int32');
SELECT accurateCastOrNull(toDateTime64('2299-12-31 23:59:59', 0, 'UTC'), 'UInt32'), accurateCastOrNull(toDateTime64('2299-12-31 23:59:59', 0, 'UTC'), 'Int64');
SELECT accurateCastOrNull(toDateTime64('1960-01-01 00:00:00', 0, 'UTC'), 'UInt32'), accurateCastOrNull(toDateTime64('2025-01-01 00:00:00.999', 3, 'UTC'), 'UInt32');
SELECT accurateCastOrNull(toTime64('10:00:00', 0), 'UInt8'), accurateCastOrNull(toTime64('10:00:00', 0), 'UInt16');

SELECT accurateCast(toDate('2025-01-01'), 'Bool');

SELECT accurateCast(toDateTime64('1960-01-01 00:00:00', 0, 'UTC'), 'UInt16'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(toIntervalSecond(300), 'UInt8'); -- { serverError CANNOT_CONVERT_TYPE }

SELECT accurateCastOrDefault(toDate('2025-01-01'), 'Int8'), accurateCastOrDefault(toDate('2025-01-01'), 'Int8', toInt8(-7));
SELECT toUInt8OrDefault(toDate('2025-01-01')), toUInt8OrDefault(toDateTime64('1960-01-01 00:00:00', 0, 'UTC'), toUInt8(9));

SELECT d, accurateCastOrNull(d, 'UInt8') FROM values('d Nullable(Date)', ('1970-01-02'), ('2025-01-01'), (NULL));
SELECT accurateCastOrNull(toLowCardinality(toDate('2025-01-01')), 'UInt8') SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT accurateCast([toDate('1970-01-02'), toDate('2025-01-01')], 'Array(UInt8)'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCastOrNull(materialize(toDate('2025-01-01')), 'UInt8');

SELECT toDate('2025-01-01') IN (SELECT toUInt8(121)), toDate('1970-01-02') IN (SELECT toUInt8(1));
SELECT toIntervalSecond(300) IN (SELECT toUInt8(44));
SELECT toUInt8(121) IN [toDate('2025-01-01')];

-- A key type that cannot be Nullable: a row holding a value that does not fit is not a member, and the query does not fail.
SELECT [toDate('2025-01-01')] IN (SELECT [toUInt8(1)]), [toDate('2025-01-01')] IN (SELECT [toUInt8(121)]), [toDate('1970-01-02')] IN (SELECT [toUInt8(1)]);
SELECT [toUInt16(20089)] IN (SELECT [toUInt8(1)]), map(toUInt16(20089), 1) IN (SELECT map(toUInt8(1), 1)), map(toDate('2025-01-01'), 1) IN (SELECT map(toUInt8(121), 1));
SELECT arr, arr IN (SELECT [toUInt8(1)]), arr NOT IN (SELECT [toUInt8(1)]) FROM (SELECT [toDate(1)] AS arr UNION ALL SELECT [toDate('2025-01-01')] UNION ALL SELECT [toDate(1), toDate('2025-01-01')]) ORDER BY arr;
SELECT [CAST(NULL, 'Nullable(Date)'), toDate('2025-01-01')] IN (SELECT [CAST(NULL, 'Nullable(UInt8)'), 121]), [CAST(NULL, 'Nullable(Date)'), toDate(5)] IN (SELECT [CAST(NULL, 'Nullable(UInt8)'), 5]) SETTINGS transform_null_in = 1;
SELECT [[toDate(1)], [toDate('2025-01-01')]] IN (SELECT [[toUInt8(1)], [toUInt8(121)]]), [(toDate('2025-01-01'), 1)] IN (SELECT [(toUInt8(121), 1)]);
SELECT ['abc'] IN (SELECT [toUInt8(1)]), ['1'] IN (SELECT [toUInt8(1)]);
SELECT s, [s] IN (SELECT [CAST(42, 'Nullable(Int32)')]), [s] IN (SELECT [CAST(NULL, 'Nullable(Int32)')]), map('k', s) IN (SELECT map('k', CAST(42, 'Nullable(Int32)'))), ([s], 1) IN (SELECT ([CAST(42, 'Nullable(Int32)')], 1)) FROM values('s String', 'abc', '42') ORDER BY s;
SELECT count() FROM numbers(1000) WHERE [toUInt16(number)] IN (SELECT [toUInt8(number)] FROM numbers(256));
SELECT materialize([(toUInt16(257), toUInt8(1))]) IN (SELECT map(toUInt8(1), toUInt8(1))), materialize(([toUInt16(257)], [toUInt8(1)])) IN (SELECT map(toUInt8(1), toUInt8(1))), materialize([(toUInt16(1), toUInt8(1))]) IN (SELECT map(toUInt8(1), toUInt8(1)));
SELECT materialize([CAST(NULL, 'Nullable(Date)')]) IN (SELECT [toUInt8(0)]), materialize(map(1, CAST(NULL, 'Nullable(UInt8)'))) IN (SELECT map(1, toUInt8(0))), materialize([CAST(NULL, 'Nullable(UInt16)'), 1]) IN (SELECT [CAST(NULL, 'Nullable(UInt8)'), 1]);
SELECT materialize(CAST(tuple([toUInt16(257)]), 'Nullable(Tuple(Array(UInt16)))')) IN (SELECT CAST(tuple([toUInt8(1)]), 'Nullable(Tuple(Array(UInt8)))')), materialize(CAST(tuple([toUInt16(1)]), 'Nullable(Tuple(Array(UInt16)))')) IN (SELECT CAST(tuple([toUInt8(1)]), 'Nullable(Tuple(Array(UInt8)))')) SETTINGS transform_null_in = 1;
SELECT materialize([CAST(tuple(toUInt16(257)), 'Nullable(Tuple(UInt16))')]) IN (SELECT [CAST(tuple(toUInt8(1)), 'Nullable(Tuple(UInt8))')]), materialize([CAST(NULL, 'Nullable(Tuple(UInt16))')]) IN (SELECT [tuple(toUInt8(1))]), materialize([CAST(NULL, 'Nullable(Tuple(UInt16))')]) IN (SELECT [CAST(NULL, 'Nullable(Tuple(UInt8))')]);
SELECT materialize([tuple([toUInt16(257)])]) IN (SELECT [CAST(tuple([toUInt8(1)]), 'Nullable(Tuple(Array(UInt8)))')]), materialize([tuple([toUInt16(1)])]) IN (SELECT [CAST(tuple([toUInt8(1)]), 'Nullable(Tuple(Array(UInt8)))')]);
SELECT materialize(map('k', CAST([toUInt16(257)], 'Variant(Array(UInt16), String)'))) IN (SELECT map('k', [toUInt8(1)])), materialize(map('k', CAST([toUInt16(1)], 'Variant(Array(UInt16), String)'))) IN (SELECT map('k', [toUInt8(1)]));
-- A NULL of a `Variant` fits a `Nullable` element, and the nested value of a NULL row is not converted.
SELECT materialize([CAST(NULL, 'Variant(Tuple(Array(UInt8)), String)')]) IN (SELECT [CAST(NULL, 'Nullable(Tuple(Array(UInt8)))')]), materialize([CAST(NULL, 'Variant(Tuple(Array(UInt8)), String)')]) NOT IN (SELECT [CAST(NULL, 'Nullable(Tuple(Array(UInt8)))')]), materialize(map('k', CAST(NULL, 'Variant(Tuple(Array(UInt8)), String)'))) IN (SELECT map('k', CAST(NULL, 'Nullable(Tuple(Array(UInt8)))')));
-- A valid `Enum` value inside a `Variant` alternative converts.
WITH CAST(tuple(CAST('a', 'Enum8(\'a\' = 1)')), 'Variant(Tuple(Enum8(\'a\' = 1)), UInt8)') AS v SELECT materialize([v]) IN (SELECT [tuple('a')]), materialize([v]) NOT IN (SELECT [tuple('a')]), materialize(map('k', v)) IN (SELECT map('k', tuple('a')));
WITH CAST(tuple(CAST('b', 'Enum8(\'a\' = 1, \'b\' = 2)')), 'Variant(Tuple(Enum8(\'a\' = 1, \'b\' = 2)), UInt8)') AS v SELECT materialize([v]) IN (SELECT [tuple('a')]), materialize([v]) IN (SELECT [tuple('b')]), materialize([v]) NOT IN (SELECT [tuple('b')]);
DROP TABLE IF EXISTS t_nullable_enum;
CREATE TABLE t_nullable_enum (a Array(Nullable(Tuple(Enum8('a' = 1), Array(UInt16)))), m Map(String, Nullable(Tuple(Enum8('a' = 1), Array(UInt16)))), n Nullable(Tuple(Enum8('a' = 1), Array(UInt16)))) ENGINE = Memory;
INSERT INTO t_nullable_enum VALUES ([NULL], map('k', NULL), NULL), ([NULL, ('a', [1])], map('k', ('a', [1])), ('a', [1])), ([NULL, ('a', [257])], map('k', ('a', [257])), ('a', [257]));
SELECT a, a IN (SELECT CAST([NULL], 'Array(Nullable(Tuple(String, Array(UInt8))))') UNION ALL SELECT CAST([NULL, ('a', [1])], 'Array(Nullable(Tuple(String, Array(UInt8))))')), a NOT IN (SELECT CAST([NULL], 'Array(Nullable(Tuple(String, Array(UInt8))))')) FROM t_nullable_enum ORDER BY length(a), toString(a);
SELECT m, m IN (SELECT map('k', CAST(NULL, 'Nullable(Tuple(String, Array(UInt8)))')) UNION ALL SELECT map('k', CAST(('a', [1]), 'Nullable(Tuple(String, Array(UInt8)))'))) FROM t_nullable_enum ORDER BY toString(m);
SELECT n, n IN (SELECT CAST(NULL, 'Nullable(Tuple(String, Array(UInt8)))') UNION ALL SELECT CAST(('a', [1]), 'Nullable(Tuple(String, Array(UInt8)))')) FROM t_nullable_enum ORDER BY toString(n) SETTINGS transform_null_in = 1;
DROP TABLE t_nullable_enum;
-- A widening conversion has no value to reject, but a NULL still fails an element type that cannot hold it.
SELECT [toUInt32(5)] IN (SELECT [toUInt64(5)]), materialize([CAST(NULL, 'Nullable(UInt32)'), 5]) IN (SELECT [toUInt64(5)]), materialize([CAST(NULL, 'Nullable(UInt32)'), 5]) IN (SELECT [CAST(NULL, 'Nullable(UInt64)'), 5]);
-- Named tuple elements convert by name.
SELECT [CAST((1, 300), 'Nullable(Tuple(a UInt8, b UInt16))')] IN (SELECT [CAST((1, 1), 'Nullable(Tuple(b UInt8, a UInt16))')]), [CAST((1, 2), 'Nullable(Tuple(a UInt8, b UInt16))')] IN (SELECT [CAST((2, 1), 'Nullable(Tuple(b UInt8, a UInt16))')]);

-- Float targets keep the plain conversion, so the index keeps the granule that `IN` matches.
DROP TABLE IF EXISTS t_float_key;
CREATE TABLE t_float_key (k Float32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_float_key VALUES (36000.1);
SELECT count() FROM t_float_key WHERE k IN (SELECT toTime64('10:00:00.1', 3)) SETTINGS use_index_for_in_with_subqueries = 0;
SELECT count() FROM t_float_key WHERE k IN (SELECT toTime64('10:00:00.1', 3));
DROP TABLE t_float_key;
