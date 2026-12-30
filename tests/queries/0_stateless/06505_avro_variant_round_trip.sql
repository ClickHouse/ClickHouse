-- Tags: no-fasttest
-- no-fasttest: the Avro format is not built in the fast test

-- A `Variant` written to Avro is read back with the same type, also when Avro stores an alternative as another type (`UInt32` as `int`).

SET allow_suspicious_variant_types = 1;
SET engine_file_truncate_on_insert = 1;

SELECT '-- Types that Avro output supports, as an alternative';
CREATE TABLE types
(
    c1 Variant(UInt8, Float32), c2 Variant(Int8, Float32), c3 Variant(UInt16, Float32), c4 Variant(UInt32, Float32), c5 Variant(UInt64, Float32),
    c6 Variant(Int128, Float32), c7 Variant(UInt256, Float32), c8 Variant(Date, Float32), c9 Variant(DateTime('UTC'), Float32),
    c10 Variant(DateTime64(3, 'UTC'), Float32), c11 Variant(DateTime64(9, 'UTC'), Float32), c12 Variant(IPv4, Float32), c13 Variant(IPv6, Float32),
    c14 Variant(Enum8('a' = 1, 'b' = 5), Float32), c15 Variant(LowCardinality(String), Float32), c16 Variant(Array(Nullable(UInt32)), Float32),
    c17 Variant(Tuple(UInt32, String), Float32), c18 Variant(Tuple(a UInt32, b Date), Float32), c19 Variant(Map(UInt32, UInt64), Float32),
    c20 Variant(Point, Float32), c21 Variant(Bool, Float32), c22 Variant(UUID, Float32), c23 Variant(Decimal(9, 2), Float32)
) ENGINE = File(Avro);
INSERT INTO types SELECT
    200::UInt8, -100::Int8, 60000::UInt16, 4000000000::UInt32, 18446744073709551615::UInt64,
    -5::Int128, 6::UInt256, '2020-01-02'::Date, '2020-01-02 03:04:05'::DateTime('UTC'),
    '2020-01-02 03:04:05.678'::DateTime64(3, 'UTC'), '2020-01-02 03:04:05.678901234'::DateTime64(9, 'UTC'), '1.2.3.4'::IPv4, '::1'::IPv6,
    'b'::Enum8('a' = 1, 'b' = 5), 'lc'::LowCardinality(String), [4000000000, NULL]::Array(Nullable(UInt32)),
    (4000000000, 'x')::Tuple(UInt32, String), (4000000000, '2020-01-02')::Tuple(a UInt32, b Date), map(1, 18446744073709551615)::Map(UInt32, UInt64),
    (1, 2)::Point, true::Bool, '00000000-0000-0000-0000-000000000001'::UUID, 1.25::Decimal(9, 2);
SELECT * FROM types FORMAT Vertical;
SELECT * APPLY variantType FROM types FORMAT Vertical;

SELECT '-- One alternative';
-- The `file` function uses the settings of the query. A `File` table uses only the settings of the server and of its `SETTINGS` clause.
INSERT INTO FUNCTION file(currentDatabase() || '_one_alternative.avro', Avro, 'id UInt32, i Variant(Int32), u Variant(UUID), d Variant(Decimal(9, 2)), a Variant(Array(UInt32))')
    VALUES (1, -1, '00000000-0000-0000-0000-000000000001', 1.25, [1, 4000000000]), (2, NULL, NULL, NULL, NULL);
SELECT * FROM file(currentDatabase() || '_one_alternative.avro', Avro, 'id UInt32, i Variant(Int32), u Variant(UUID), d Variant(Decimal(9, 2)), a Variant(Array(UInt32))')
    ORDER BY id SETTINGS input_format_null_as_default = 1;
SELECT * FROM file(currentDatabase() || '_one_alternative.avro', Avro, 'id UInt32, i Variant(Int32), u Variant(UUID), d Variant(Decimal(9, 2)), a Variant(Array(UInt32))')
    ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT '-- Nested';
CREATE TABLE nested
(
    id UInt32,
    v Variant(UInt32, String),
    a Array(Variant(UInt32, String)),
    m Map(String, Variant(UInt32, String)),
    t Tuple(x Variant(UInt32, String)),
    n Variant(Array(Variant(UInt32, String)), Int32)
) ENGINE = File(Avro);
INSERT INTO nested VALUES
    (1, 4000000000, [4000000000, 'a', NULL], {'k1': 4000000000, 'k2': 'b'}, tuple(4000000000), [4000000000, 'c', NULL]),
    (2, 'str', [], {}, tuple('d'), -1),
    (3, NULL, [NULL], {'k3': NULL}, tuple(NULL), NULL);
SELECT * FROM nested ORDER BY id;
SELECT variantType(v), arrayMap(x -> variantType(x), a), variantType(t.x), variantType(n) FROM nested ORDER BY id;

SELECT '-- Nullable(Tuple) inside an alternative, read with enable_nullable_tuple_type = 0';
SET enable_nullable_tuple_type = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_nullable_tuple.avro', Avro, 'v Variant(String, Tuple(inner Nullable(Tuple(y Int64))))')
    SELECT tuple(tuple(42))::Tuple(inner Nullable(Tuple(y Int64)));
INSERT INTO FUNCTION file(currentDatabase() || '_nested_nullable_tuple.avro', Avro, 'v Variant(String, Tuple(x Variant(Tuple(a Nullable(Tuple(y Int64))), Tuple(a Tuple(y Int64)))))')
    SELECT tuple(tuple(tuple(42))::Tuple(a Tuple(y Int64)))::Tuple(x Variant(Tuple(a Nullable(Tuple(y Int64))), Tuple(a Tuple(y Int64))));
CREATE TABLE both_tuples (id UInt32, v Variant(Tuple(inner Nullable(Tuple(y Int64))), Tuple(inner Tuple(y Int64)))) ENGINE = File(Avro) SETTINGS enable_nullable_tuple_type = 0;
INSERT INTO both_tuples
    SELECT 1, tuple(NULL)::Tuple(inner Nullable(Tuple(y Int64)))::Variant(Tuple(inner Nullable(Tuple(y Int64))), Tuple(inner Tuple(y Int64)))
    UNION ALL
    SELECT 2, tuple(tuple(43))::Tuple(inner Tuple(y Int64))::Variant(Tuple(inner Nullable(Tuple(y Int64))), Tuple(inner Tuple(y Int64)));
SET enable_nullable_tuple_type = 0;
SELECT v, toTypeName(v), variantType(v) FROM file(currentDatabase() || '_nullable_tuple.avro');
SELECT v, toTypeName(v), variantType(v) FROM file(currentDatabase() || '_nested_nullable_tuple.avro');
SELECT id, v, variantType(v) FROM both_tuples ORDER BY id;

SELECT '-- The alternative is found by type, not by position';
INSERT INTO FUNCTION file(currentDatabase() || '_position.avro', Avro, 'id UInt32, v Variant(Int64, UInt32)')
    SELECT number, if(number = 0, 5000000000::Int64::Variant(Int64, UInt32), 4000000000::UInt32::Variant(Int64, UInt32)) FROM numbers(2);
SELECT v, variantType(v) FROM file(currentDatabase() || '_position.avro', Avro, 'id UInt32, v Variant(UInt32, UInt64)') ORDER BY id;

SELECT '-- Map keys at the limits of a smaller integer type';
INSERT INTO FUNCTION file(currentDatabase() || '_keys_limits.avro', Avro, 'v Variant(Map(UInt32, String), Float32)') SELECT map(0, 'a', 255, 'b')::Map(UInt32, String);
SELECT v, variantType(v) FROM file(currentDatabase() || '_keys_limits.avro', Avro, 'v Variant(Map(UInt8, String), Float32)');

SELECT '-- The regular expression for writing `String` is not used for reading, so it can be invalid';
INSERT INTO FUNCTION file(currentDatabase() || '_pattern.avro', Avro, 'v Variant(UInt32, String)') SELECT 'str';
SELECT v, variantType(v) FROM file(currentDatabase() || '_pattern.avro', Avro, 'v Variant(UInt32, String)')
    SETTINGS output_format_avro_string_column_pattern = '[';

SELECT '-- Errors';
-- Alternatives with equal Avro types cannot be told apart.
INSERT INTO FUNCTION file(currentDatabase() || '_equal_1.avro', Avro, 'v Variant(IPv6, Int128)') SELECT 1::Int128;
SELECT * FROM file(currentDatabase() || '_equal_1.avro', Avro, 'v Variant(IPv6, Int128)'); -- { serverError ILLEGAL_COLUMN }
INSERT INTO FUNCTION file(currentDatabase() || '_equal_2.avro', Avro, 'v Variant(FixedString(16), IPv6)') SELECT '::1'::IPv6;
SELECT * FROM file(currentDatabase() || '_equal_2.avro', Avro, 'v Variant(FixedString(16), IPv6)'); -- { serverError BAD_ARGUMENTS }
-- `long` is not narrowed to `UInt32`.
INSERT INTO FUNCTION file(currentDatabase() || '_long.avro', Avro, 'v Variant(UInt64, String)') SELECT 1::UInt64;
SELECT * FROM file(currentDatabase() || '_long.avro', Avro, 'v Variant(UInt32, String)'); -- { serverError ILLEGAL_COLUMN }
-- An `int` that does not fit into the alternative is not narrowed either.
INSERT INTO FUNCTION file(currentDatabase() || '_int.avro', Avro, 'v Variant(Int32, String), a Variant(Array(Int32), String)') SELECT 70000::Int32, [-1]::Array(Int32);
SELECT v FROM file(currentDatabase() || '_int.avro', Avro, 'v Variant(UInt8, String)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT v FROM file(currentDatabase() || '_int.avro', Avro, 'v Variant(Int8, String)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT v FROM file(currentDatabase() || '_int.avro', Avro, 'v Variant(UInt16, String)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT v FROM file(currentDatabase() || '_int.avro', Avro, 'v Variant(Int16, String)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT a FROM file(currentDatabase() || '_int.avro', Avro, 'a Variant(Array(UInt8), String)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
-- The same for integer map keys, which Avro stores as text: `257` must not become a second key `1`.
INSERT INTO FUNCTION file(currentDatabase() || '_keys.avro', Avro, 'v Variant(Map(UInt32, String), Float32), n Variant(Array(Map(Int32, String)), Float32)')
    SELECT map(1, 'a', 257, 'b')::Map(UInt32, String), [map(-129, 'c')]::Array(Map(Int32, String));
SELECT v FROM file(currentDatabase() || '_keys.avro', Avro, 'v Variant(Map(UInt8, String), Float32)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT n FROM file(currentDatabase() || '_keys.avro', Avro, 'n Variant(Array(Map(Int8, String)), Float32)'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
-- Alternatives that cannot be written to Avro do not affect the lookup of the others.
INSERT INTO FUNCTION file(currentDatabase() || '_not_writable.avro', Avro, 'v Variant(UInt32)') SELECT 1::UInt32;
SELECT * FROM file(currentDatabase() || '_not_writable.avro', Avro, 'v Variant(Tuple(`a b` Tuple(x Int32)), Time, UInt32)')
    SETTINGS enable_time_time64_type = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE types, nested, both_tuples;
