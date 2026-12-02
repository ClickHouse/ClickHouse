-- A string literal in `IN` is parsed as the type of the left-hand side. This covers the types the set builder converts
-- column-natively - numbers, `Bool`, `Decimal`, `Date`, `Date32`, `DateTime`, `Enum`, `UUID`, `IPv4`, `IPv6`, also
-- under `Nullable` and `LowCardinality` - with literals that are not representable (left out of the set), an unknown
-- `Enum` name, and texts that do not parse.

-- A `LowCardinality` key of a non-string type, to cover the conversion of the set elements into it.
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_in_string_literals;
CREATE TABLE t_in_string_literals
(
    u8 UInt8,
    i64 Int64,
    u256 UInt256,
    f32 Float32,
    f64 Float64,
    b Bool,
    dec Decimal32(2),
    d Date,
    d32 Date32,
    dt DateTime('UTC'),
    e Enum8('a' = 1, 'b' = 2, 'c' = 3),
    id UUID,
    ip4 IPv4,
    ip6 IPv6,
    nd Nullable(Date),
    lc LowCardinality(Nullable(UInt32))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_in_string_literals VALUES
    (1, -5, 7, 0.1, 0.1, true, 1.23, '2024-01-08', '1900-01-01', '2024-01-08 10:11:12', 'a',
     '00000000-0000-0000-0000-000000000001', '127.0.0.1', '::ffff:127.0.0.1', '2024-01-08', 42),
    (200, 9223372036854775807, 115792089237316195423570985008687907853269984665640564039457584007913129639935, 1.5, 1e3, false, -0.5,
     '2149-06-06', '2299-12-31', '1970-01-01 00:00:00', 'c', '00000000-0000-0000-0000-000000000002', '10.0.0.1', '2001:db8::1', NULL, NULL);

SELECT 'u8', count() FROM t_in_string_literals WHERE u8 IN ('1', '200', '300', '-1');
SELECT 'u8 not in', count() FROM t_in_string_literals WHERE u8 NOT IN ('1', '300');
SELECT 'i64', count() FROM t_in_string_literals WHERE i64 IN ('-5', '9223372036854775807', '9223372036854775808');
SELECT 'u256', count() FROM t_in_string_literals WHERE u256 IN ('115792089237316195423570985008687907853269984665640564039457584007913129639935');
SELECT 'f32', count() FROM t_in_string_literals WHERE f32 IN ('0.1', '1.5');
SELECT 'f64', count() FROM t_in_string_literals WHERE f64 IN ('0.1', '1e3');
SELECT 'bool', count() FROM t_in_string_literals WHERE b IN ('true');
SELECT 'bool not in', count() FROM t_in_string_literals WHERE b NOT IN ('1');
SELECT 'decimal', count() FROM t_in_string_literals WHERE dec IN ('1.23', '-0.50', '1.234');
SELECT 'decimal out of range skipped', count() FROM t_in_string_literals WHERE dec IN ('12345678.9', '1.23');
SELECT 'date', count() FROM t_in_string_literals WHERE d IN ('2024-01-08', '2149-06-06', '2200-01-01');
SELECT 'date32', count() FROM t_in_string_literals WHERE d32 IN ('1900-01-01', '2299-12-31', '0000-01-01');
SELECT 'datetime', count() FROM t_in_string_literals WHERE dt IN ('2024-01-08 10:11:12', '1970-01-01 00:00:00');
SELECT 'datetime unix timestamp', count() FROM t_in_string_literals WHERE dt IN ('1704708672');
SELECT 'enum', count() FROM t_in_string_literals WHERE e IN ('a', '3');
SELECT 'enum not in', count() FROM t_in_string_literals WHERE e NOT IN ('b');
SELECT 'enum unknown skipped', count() FROM t_in_string_literals WHERE e IN ('a', 'zzz') SETTINGS validate_enum_literals_in_operators = 0;
SELECT count() FROM t_in_string_literals WHERE e IN ('a', 'zzz') SETTINGS validate_enum_literals_in_operators = 1; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT 'uuid', count() FROM t_in_string_literals WHERE id IN ('00000000-0000-0000-0000-000000000001');
SELECT 'ipv4', count() FROM t_in_string_literals WHERE ip4 IN ('127.0.0.1', '10.0.0.1');
SELECT 'ipv6', count() FROM t_in_string_literals WHERE ip6 IN ('::ffff:127.0.0.1');
SELECT 'nullable', count() FROM t_in_string_literals WHERE nd IN ('2024-01-08');
SELECT 'nullable not in', count() FROM t_in_string_literals WHERE nd NOT IN ('2024-01-08');
SELECT 'low cardinality', count() FROM t_in_string_literals WHERE lc IN ('42', '43');
SELECT 'materialized lhs', count() FROM t_in_string_literals WHERE materialize(d) IN ('2024-01-08');
SELECT 'fixed string literals', count() FROM t_in_string_literals WHERE u8 IN (toFixedString('1', 1), toFixedString('200', 3));
SELECT 'low cardinality literals', count() FROM t_in_string_literals WHERE u8 IN (toLowCardinality('1'), toLowCardinality('300'));
SELECT 'nullable literals', count() FROM t_in_string_literals WHERE u8 IN (toNullable('200'), NULL);
-- A `FixedString(16)` is the binary representation of an `IPv6`, not its text.
SELECT 'ipv6 binary', count() FROM t_in_string_literals WHERE ip6 IN (IPv6StringToNum('2001:db8::1'));

SELECT count() FROM t_in_string_literals WHERE u8 IN ('abc'); -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_in_string_literals WHERE u8 IN (''); -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_in_string_literals WHERE i64 IN ('1.5'); -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_in_string_literals WHERE f64 IN ('abc'); -- { serverError CANNOT_PARSE_NUMBER }
SELECT count() FROM t_in_string_literals WHERE b IN ('maybe'); -- { serverError CANNOT_PARSE_BOOL }
SELECT count() FROM t_in_string_literals WHERE dec IN ('1.2x'); -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_in_string_literals WHERE d IN ('abc'); -- { serverError CANNOT_PARSE_DATE }
SELECT count() FROM t_in_string_literals WHERE d IN ('2024-01-0x'); -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_in_string_literals WHERE dt IN ('0'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT count() FROM t_in_string_literals WHERE ip6 IN ('zz::1'); -- { serverError CANNOT_PARSE_IPV6 }

DROP TABLE t_in_string_literals;
