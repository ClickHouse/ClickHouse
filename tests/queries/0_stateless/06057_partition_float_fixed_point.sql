DROP TABLE IF EXISTS t_partition_float_decimal;
CREATE TABLE t_partition_float_decimal (d Decimal(38, 2)) ENGINE = MergeTree ORDER BY d PARTITION BY d;
INSERT INTO t_partition_float_decimal VALUES (0.10), (0.11), (0.28), (0.29), (1.25), (18446744073709551616);

ALTER TABLE t_partition_float_decimal DROP PARTITION 0.290000000000000001; -- { serverError INVALID_PARTITION_VALUE }

-- A binary float can encode 0.29 just below its decimal value. The selector still names 0.29.
ALTER TABLE t_partition_float_decimal DROP PARTITION 0.29;
ALTER TABLE t_partition_float_decimal DROP PARTITION 1250e-3;
ALTER TABLE t_partition_float_decimal DROP PARTITION CAST(0.1 AS Float32);
ALTER TABLE t_partition_float_decimal DROP PARTITION CAST(0.11 AS BFloat16);
ALTER TABLE t_partition_float_decimal DROP PARTITION 18446744073709551616;
ALTER TABLE t_partition_float_decimal DROP PARTITION 0.289; -- { serverError INVALID_PARTITION_VALUE }
SELECT d FROM t_partition_float_decimal ORDER BY d;
DROP TABLE t_partition_float_decimal;

DROP TABLE IF EXISTS t_partition_float_time;
CREATE TABLE t_partition_float_time (p Tuple(DateTime64(9, 'UTC'), Time64(3)), id UInt8)
    ENGINE = MergeTree ORDER BY id PARTITION BY p;
INSERT INTO t_partition_float_time VALUES
    (('2024-01-01 00:00:00.500000000', '00:00:01.500'), 1),
    (('2024-01-01 00:00:00.500000001', '00:00:01.500'), 2),
    (('2024-01-01 00:00:00.500000002', '00:00:01.500'), 3);

-- An optimized expression still has `Float64` precision, even when it folds to a literal.
ALTER TABLE t_partition_float_time DROP PARTITION tuple((if(1, 1704067200.500000002, missing_identifier), 1.5 AS x)); -- { serverError INVALID_PARTITION_VALUE }
-- An alias must not round a bare nanosecond timestamp through `Float64`.
ALTER TABLE t_partition_float_time DROP PARTITION tuple((1704067200.500000002 AS ts, 1.5));

-- An extra fractional digit in either field must not delete a partition.
ALTER TABLE t_partition_float_time DROP PARTITION tuple((1704067200.5000000009, 1.5)); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_float_time DROP PARTITION tuple((1704067200.5, 1.5009)); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_float_time DROP PARTITION tuple((CAST(1704067200.5 AS Float64), 1.5)); -- { serverError INVALID_PARTITION_VALUE }
SELECT id FROM t_partition_float_time ORDER BY id;

ALTER TABLE t_partition_float_time DROP PARTITION tuple((1704067200.500000001, 1.5));
SELECT id FROM t_partition_float_time ORDER BY id;
DROP TABLE t_partition_float_time;

DROP TABLE IF EXISTS t_partition_float_nullable_time;
CREATE TABLE t_partition_float_nullable_time (p Array(Nullable(Time64(3))), id UInt8)
    ENGINE = MergeTree ORDER BY id PARTITION BY p SETTINGS allow_nullable_key = 1;
INSERT INTO t_partition_float_nullable_time VALUES ([NULL], 1), (['00:00:01.500'], 2), (['00:00:01.500', '00:00:00.000'], 3), (['00:00:00.100', '00:00:00.500'], 4),
    (['00:00:00.500', '00:00:00.500'], 5);
ALTER TABLE t_partition_float_nullable_time DROP PARTITION [5000000.5]; -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_float_nullable_time DROP PARTITION tuple([1.500000000000000001, CAST(0.0 AS Float64)]); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_float_nullable_time DROP PARTITION tuple(array(CAST(0.1 AS Float32), 0.5));
ALTER TABLE t_partition_float_nullable_time DROP PARTITION tuple(array(0.5 AS x, x));
SELECT id FROM t_partition_float_nullable_time ORDER BY id;
DROP TABLE t_partition_float_nullable_time;

-- The destination scale governs literal elements even when their inferred common type would overflow.
DROP TABLE IF EXISTS t_partition_float_wide;
CREATE TABLE t_partition_float_wide (p Array(Decimal256(74))) ENGINE = MergeTree ORDER BY tuple() PARTITION BY p;
INSERT INTO t_partition_float_wide SELECT [toDecimal256('0', 74), toDecimal256('3e-74', 74)];
SET use_variant_as_common_type = 0;
ALTER TABLE t_partition_float_wide DROP PARTITION tuple(array(0, '3e-74')); -- { serverError NO_COMMON_TYPE }
SET use_variant_as_common_type = DEFAULT;
ALTER TABLE t_partition_float_wide DROP PARTITION [0, 3e-74];
SELECT count() FROM t_partition_float_wide;
DROP TABLE t_partition_float_wide;

-- A Decimal512 partition can use a scale beyond the range of Decimal256.
DROP TABLE IF EXISTS t_partition_float_decimal512;
CREATE TABLE t_partition_float_decimal512 (p Decimal512(90), id UInt8) ENGINE = MergeTree ORDER BY id PARTITION BY p;
INSERT INTO t_partition_float_decimal512 SELECT toDecimal512('3e-90', 90), 1;
INSERT INTO t_partition_float_decimal512 SELECT toDecimal512('4e-90', 90), 2;
ALTER TABLE t_partition_float_decimal512 DROP PARTITION 3e-90;
SELECT id FROM t_partition_float_decimal512 ORDER BY id;
DROP TABLE t_partition_float_decimal512;

-- The active float width determines whether neighboring decimal ticks are distinguishable.
DROP TABLE IF EXISTS t_partition_wrapped_float;
CREATE TABLE t_partition_wrapped_float (d Decimal(38, 2), n UInt8) ENGINE = MergeTree PARTITION BY d ORDER BY tuple();
INSERT INTO t_partition_wrapped_float VALUES ('1000000.00', 1), ('1000000.01', 2), ('0.10', 3);
ALTER TABLE t_partition_wrapped_float UPDATE n = 0 IN PARTITION CAST(CAST(1000000.01 AS Float32) AS Variant(Float32, String)) WHERE 1 SETTINGS mutations_sync = 2; -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_wrapped_float DROP PARTITION CAST(CAST(1000000.01 AS Float32) AS Dynamic); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_wrapped_float DROP PARTITION CAST(tuple(CAST(1000000.01 AS Float32)) AS Tuple(Dynamic)); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_wrapped_float DROP PARTITION CAST(CAST(0.1 AS Float32) AS Dynamic);
SELECT n FROM t_partition_wrapped_float ORDER BY n;
ALTER TABLE t_partition_wrapped_float DROP PARTITION CAST(CAST(1000000.01 AS Float64) AS Dynamic);
SELECT n FROM t_partition_wrapped_float;
DROP TABLE t_partition_wrapped_float;

-- Keep the active type of each element when the whole array or just its elements are wrapped.
DROP TABLE IF EXISTS t_partition_wrapped_array;
CREATE TABLE t_partition_wrapped_array (d Array(Decimal(38, 2))) ENGINE = MergeTree PARTITION BY d ORDER BY tuple();
INSERT INTO t_partition_wrapped_array VALUES (['1.00', '1000000.00']), (['1.00', '1000000.01']);
ALTER TABLE t_partition_wrapped_array DROP PARTITION tuple(CAST([CAST(1 AS Float32), CAST(1000000.01 AS Float32)] AS Dynamic)); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_wrapped_array DROP PARTITION tuple(CAST([CAST(1 AS Float32), CAST(1000000.01 AS Float32)] AS Array(Variant(Float32, String)))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_wrapped_array DROP PARTITION tuple(CAST([CAST(1 AS Dynamic), CAST(CAST(1000000.01 AS Float32) AS Dynamic)] AS Array(Dynamic))); -- { serverError INVALID_PARTITION_VALUE }
SELECT count() FROM t_partition_wrapped_array;
ALTER TABLE t_partition_wrapped_array DROP PARTITION tuple(CAST([CAST(1 AS Dynamic), CAST(CAST(1000000.01 AS Float64) AS Dynamic)] AS Array(Dynamic)));
SELECT d[2] = 1000000 FROM t_partition_wrapped_array;
DROP TABLE t_partition_wrapped_array;

-- The second map value has a different active type from the first.
DROP TABLE IF EXISTS t_partition_wrapped_map;
CREATE TABLE t_partition_wrapped_map (d Map(String, Decimal(38, 2)), id UInt8) ENGINE = MergeTree PARTITION BY d ORDER BY tuple();
INSERT INTO t_partition_wrapped_map VALUES (map('a', '1.00', 'b', '1000000.00'), 1), (map('a', '1.00', 'b', '1000000.01'), 2);
ALTER TABLE t_partition_wrapped_map DROP PARTITION tuple(CAST(map('a', CAST(1 AS Dynamic), 'b', CAST(CAST(1000000.01 AS Float32) AS Dynamic)) AS Map(String, Dynamic))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_wrapped_map DROP PARTITION tuple(CAST(map('a', CAST(1 AS Dynamic), 'b', CAST(CAST(1000000.01 AS Float64) AS Dynamic)) AS Map(String, Dynamic)));
SELECT id FROM t_partition_wrapped_map;
DROP TABLE t_partition_wrapped_map;

DROP TABLE IF EXISTS t_partition_wrapped_tuple;
CREATE TABLE t_partition_wrapped_tuple (d Decimal(38, 2), b UInt8) ENGINE = MergeTree PARTITION BY (d, b) ORDER BY tuple();
INSERT INTO t_partition_wrapped_tuple VALUES ('1000000.00', 1), ('1000000.01', 1);
ALTER TABLE t_partition_wrapped_tuple DROP PARTITION CAST(tuple(CAST(1000000.01 AS Float32), 1) AS Dynamic); -- { serverError INVALID_PARTITION_VALUE }
SELECT count() FROM t_partition_wrapped_tuple;
DROP TABLE t_partition_wrapped_tuple;

-- Resolve aliases before a common array or map type widens an ambiguous `Float32`.
DROP TABLE IF EXISTS t_partition_alias_float;
CREATE TABLE t_partition_alias_float (p Array(Decimal(38, 2)), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_alias_float VALUES (['1000000.00', '0.00'], 1), (['1000000.01', '0.00'], 2), (['0.10', '0.10'], 3), (['2.00', '3.00', '3.00'], 4);
-- A `Replicated` database requires literal mutation selectors. Exercise the alias expression in a local partition drop.
ALTER TABLE t_partition_alias_float UPDATE id = 0 IN PARTITION tuple(array(CAST(1000000.01 AS Float32), CAST(0 AS Float64))) WHERE 1 SETTINGS mutations_sync = 2; -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(CAST(1000000.01 AS Float32) AS x, CAST(x - x AS Float64))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(CAST(1000000.01 AS Float32) AS x, CAST(0 AS Float64))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(CAST(0.1 AS Float32) AS x, x));
-- A lambda's local alias is invisible to its siblings and may shadow an outer alias.
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(arraySum(arrayMap(n -> (2 AS x), [1])), x)); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(arraySum(arrayMap(n -> (2 AS x), [1])), 3 AS x, x));
-- Expanding two `untuple` calls can move a literal without changing the argument count.
INSERT INTO t_partition_alias_float VALUES (['1.00', '2.00', '3.00'], 5), (['1.00', '1.00', '3.00'], 6);
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(untuple(tuple()), 1 AS x, untuple(tuple(2, 3))));
-- A lambda called `array` takes precedence over the built-in constructor.
INSERT INTO t_partition_alias_float VALUES (['2.00', '3.00'], 7), (['1.00', '3.00'], 8);
ALTER TABLE t_partition_alias_float DROP PARTITION tuple(array(1 AS x, length(arrayMap(((a, b) -> [2, 3]) AS array, [1], [1]))));
SELECT id FROM t_partition_alias_float ORDER BY id;
DROP TABLE t_partition_alias_float;

DROP TABLE IF EXISTS t_partition_alias_map;
CREATE TABLE t_partition_alias_map (p Map(String, Decimal(38, 2)), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_alias_map VALUES (map('a', '1000000.00', 'b', '0.00'), 1), (map('a', '1000000.01', 'b', '0.00'), 2);
ALTER TABLE t_partition_alias_map DROP PARTITION tuple(map(2)('a', 1000000, 'b', 0)); -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }
ALTER TABLE t_partition_alias_map DROP PARTITION tuple(map('a', CAST(1000000.01 AS Float32) AS x, 'b', CAST(0 AS Float64))); -- { serverError INVALID_PARTITION_VALUE }
SELECT id FROM t_partition_alias_map ORDER BY id;
DROP TABLE t_partition_alias_map;

-- The analyzer can infer a variant for a mixed literal in an aliased tuple.
DROP TABLE IF EXISTS t_partition_alias_mixed;
CREATE TABLE t_partition_alias_mixed (p Tuple(Array(Decimal(38, 2)), UInt8)) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_alias_mixed VALUES ((['0.00', '0.10'], 1));
ALTER TABLE t_partition_alias_mixed DROP PARTITION tuple(([0, '0.10'], 1 AS x)) SETTINGS use_variant_as_common_type = 1;
SELECT count() FROM t_partition_alias_mixed;
DROP TABLE t_partition_alias_mixed;

-- A reference to an array alias is checked against its own destination scale.
DROP TABLE IF EXISTS t_alias_ref;
CREATE TABLE t_alias_ref (p Tuple(Array(UInt64), Array(Decimal(38, 2))), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_alias_ref VALUES (([1000000, 0], ['1000000.00', '0.00']), 1), (([1000000, 0], ['1000000.01', '0.00']), 2);
ALTER TABLE t_alias_ref DROP PARTITION tuple((array(CAST(1000000.01 AS Float32), CAST(0 AS Float64)) AS a, a)); -- { serverError INVALID_PARTITION_VALUE }
SELECT id FROM t_alias_ref ORDER BY id;
DROP TABLE t_alias_ref;

-- Validate constructor parameters before using any arguments as partition values.
DROP TABLE IF EXISTS t_partition_constructor;
CREATE TABLE t_partition_constructor (p Array(Decimal(10, 2)), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_constructor VALUES (['1.00'], 1), (['1.00', '2.00'], 2), (['3.00', '4.00'], 3);
ALTER TABLE t_partition_constructor DROP PARTITION tuple(array(2)(1)); -- { serverError FUNCTION_CANNOT_HAVE_PARAMETERS }
ALTER TABLE t_partition_constructor DROP PARTITION tuple(array(untuple(tuple(1, 2))));
ALTER TABLE t_partition_constructor DROP PARTITION tuple(array(untuple(tuple(3, 4)) AS x));
SELECT id FROM t_partition_constructor ORDER BY id;
DROP TABLE t_partition_constructor;

-- Expansion shifts the last literal and projects the tuple's own literals.
DROP TABLE IF EXISTS t_partition_expanded;
CREATE TABLE t_partition_expanded (p Array(Decimal(38, 2)), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_expanded VALUES (['0.00', '1.00', '0.28'], 1), (['0.00', '1.00', '0.29'], 2);
ALTER TABLE t_partition_expanded DROP PARTITION tuple(array(untuple(tuple(0, 1)), 0.290000000000000001)); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded DROP PARTITION tuple(array(0, untuple(tuple(1, 0.290000000000000001)))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded DROP PARTITION tuple(array(0, untuple(untuple(tuple(tuple(1, 0.290000000000000001)))))); -- { serverError INVALID_PARTITION_VALUE }
-- A replicated database can reject a non-literal mutation before partition conversion.
ALTER TABLE t_partition_expanded UPDATE id = 0 IN PARTITION tuple(array(untuple(tuple(0, 1)), 0.290000000000000001)) WHERE 1 SETTINGS mutations_sync = 2; -- { serverError INVALID_PARTITION_VALUE, NOT_IMPLEMENTED }
SELECT id FROM t_partition_expanded ORDER BY id;
DROP TABLE t_partition_expanded;

DROP TABLE IF EXISTS t_partition_expanded_map;
CREATE TABLE t_partition_expanded_map (p Map(String, Decimal(38, 2)), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_expanded_map VALUES (map('a', '1.00', 'b', '0.29'), 1);
ALTER TABLE t_partition_expanded_map DROP PARTITION tuple(map(untuple(tuple('a', 1)), 'b', 0.290000000000000001)); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded_map DROP PARTITION tuple(map('a', 1, untuple(('b', 0.290000000000000001)))); -- { serverError INVALID_PARTITION_VALUE }
SELECT id FROM t_partition_expanded_map;
DROP TABLE t_partition_expanded_map;

DROP TABLE IF EXISTS t_partition_expanded_time;
CREATE TABLE t_partition_expanded_time (p Array(DateTime64(9, 'UTC')), id UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_partition_expanded_time VALUES (['2024-01-01 00:00:00.500000001'], 1), (['2024-01-01 00:00:00.500000002'], 2);
ALTER TABLE t_partition_expanded_time DROP PARTITION tuple(array(untuple(1704067200.500000002), toUInt8(length(arrayMap((n -> n) AS untuple, [1]))))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded_time DROP PARTITION tuple(array(map(untuple(tuple(1704067200.500000002))), toUInt8(length(arrayMap((n -> n) AS map, [1]))))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded_time DROP PARTITION tuple(array(1704067200.500000002 AS x, if(1, x, missing_identifier))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded_time DROP PARTITION tuple(array(untuple(tuple(CAST(1704067200.500000002 AS Float64))))); -- { serverError INVALID_PARTITION_VALUE }
ALTER TABLE t_partition_expanded_time DROP PARTITION tuple(array(untuple(tuple(1704067200.500000002))));
SELECT id FROM t_partition_expanded_time;
DROP TABLE t_partition_expanded_time;
