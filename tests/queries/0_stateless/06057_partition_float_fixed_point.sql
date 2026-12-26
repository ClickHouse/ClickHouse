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
    (('2024-01-01 00:00:00.500000001', '00:00:01.500'), 2);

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
DROP TABLE t_partition_wrapped_array;

DROP TABLE IF EXISTS t_partition_wrapped_tuple;
CREATE TABLE t_partition_wrapped_tuple (d Decimal(38, 2), b UInt8) ENGINE = MergeTree PARTITION BY (d, b) ORDER BY tuple();
INSERT INTO t_partition_wrapped_tuple VALUES ('1000000.00', 1), ('1000000.01', 1);
ALTER TABLE t_partition_wrapped_tuple DROP PARTITION CAST(tuple(CAST(1000000.01 AS Float32), 1) AS Dynamic); -- { serverError INVALID_PARTITION_VALUE }
SELECT count() FROM t_partition_wrapped_tuple;
DROP TABLE t_partition_wrapped_tuple;
