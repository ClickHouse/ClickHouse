-- A folded typed constant in a key expression must not be named like a constant of another type,
-- otherwise the primary key is matched against a predicate over a different expression.
-- Structural matching compares the constants by value and type, so this is about matching by name.
SET analyze_index_match_key_by_structure = 0;

DROP TABLE IF EXISTS t_key_uint128;
DROP TABLE IF EXISTS t_key_uuid;
DROP TABLE IF EXISTS t_key_string;

CREATE TABLE t_key_uint128 (x UInt64) ENGINE = MergeTree
ORDER BY (cityHash64(x, toUInt128(1)) + 1)
SETTINGS index_granularity = 1;
INSERT INTO t_key_uint128 SELECT number FROM numbers(1000);

SELECT x FROM t_key_uint128 WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1');
SELECT number FROM numbers(1000) WHERE cityHash64(number, '1') = cityHash64(toUInt64(1), '1');
SELECT x FROM t_key_uint128 WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1));

CREATE TABLE t_key_uuid (x UInt64) ENGINE = MergeTree
ORDER BY (cityHash64(x, toUUID('00000000-0000-0000-0000-000000000001')) + 1)
SETTINGS index_granularity = 1;
INSERT INTO t_key_uuid SELECT number FROM numbers(1000);

SELECT x FROM t_key_uuid
WHERE cityHash64(x, '00000000-0000-0000-0000-000000000001') = cityHash64(toUInt64(1), '00000000-0000-0000-0000-000000000001');

-- A folded typed constant in the predicate must be named with its type as well, so it matches a key over
-- the same typed constant and does not match a key over a constant of another type.
CREATE TABLE t_key_string (x UInt64) ENGINE = MergeTree
ORDER BY (cityHash64(x, '1') + 1)
SETTINGS index_granularity = 1;
INSERT INTO t_key_string SELECT number FROM numbers(1000);

SELECT x FROM t_key_string WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1));
SELECT x FROM t_key_uint128 WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS force_primary_key = 1;

DROP TABLE t_key_uint128;
DROP TABLE t_key_uuid;
DROP TABLE t_key_string;

-- `Dynamic` constants do not keep the stored type, so two of them with different stored types must not be matched by name.
DROP TABLE IF EXISTS t_key_dynamic;
CREATE TABLE t_key_dynamic (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(toString(tuple(x, CAST(toDate(1), 'Dynamic')))) + 1
SETTINGS index_granularity = 1;
INSERT INTO t_key_dynamic SELECT number FROM numbers(1000);

SELECT x FROM t_key_dynamic
WHERE cityHash64(toString(tuple(x, CAST(toUInt16(1), 'Dynamic')))) = cityHash64(toString(tuple(toUInt64(1), CAST(toUInt16(1), 'Dynamic'))));

-- A folded `Array(Variant)` constant with elements of different types in a predicate must not throw.
DROP TABLE IF EXISTS t_plain_key;
CREATE TABLE t_plain_key (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_plain_key VALUES (0), (1), (2);

SELECT x FROM t_plain_key
WHERE [CAST(x, 'Variant(UInt64, String)'), CAST('a', 'Variant(UInt64, String)')] = [CAST(toUInt64(1), 'Variant(UInt64, String)'), CAST('a', 'Variant(UInt64, String)')];

-- The same for `JSON` constants: both `Date` and `UInt16` leaves are `1` in a `Field`.
DROP TABLE IF EXISTS t_key_json;
CREATE TABLE t_key_json (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(toString(tuple(x, CAST(map('d', toDate(1)), 'JSON')))) + 1
SETTINGS index_granularity = 1;
INSERT INTO t_key_json SELECT number FROM numbers(1000);

SELECT x FROM t_key_json
WHERE cityHash64(toString(tuple(x, CAST(map('d', toUInt16(1)), 'JSON')))) = cityHash64(toString(tuple(toUInt64(1), CAST(map('d', toUInt16(1)), 'JSON'))));

-- The same `Array(Variant)` constant in a key expression must not fail either.
DROP TABLE IF EXISTS t_key_variant_array;
CREATE TABLE t_key_variant_array (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(toString(tuple(x, [CAST(toUInt64(1), 'Variant(UInt64, String)'), CAST('a', 'Variant(UInt64, String)')])))
SETTINGS index_granularity = 1;
INSERT INTO t_key_variant_array SELECT number FROM numbers(1000);

SELECT x FROM t_key_variant_array
WHERE cityHash64(toString(tuple(x, [CAST(toUInt64(1), 'Variant(UInt64, String)'), CAST('a', 'Variant(UInt64, String)')])))
    = cityHash64(toString(tuple(toUInt64(1), [CAST(toUInt64(1), 'Variant(UInt64, String)'), CAST('a', 'Variant(UInt64, String)')])));

-- A key over a `Variant` of other types has the same spelling and must not match either.
DROP TABLE IF EXISTS t_key_variant_types;
CREATE TABLE t_key_variant_types (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(x, [CAST(toUInt8(1), 'Variant(String, UInt8)'), CAST('a', 'Variant(String, UInt8)')])
SETTINGS index_granularity = 1;
INSERT INTO t_key_variant_types SELECT number FROM numbers(1000);

SELECT x FROM t_key_variant_types
WHERE cityHash64(x, [CAST(toUInt64(1), 'Variant(String, UInt64)'), CAST('a', 'Variant(String, UInt64)')])
    = cityHash64(toUInt64(1), [CAST(toUInt64(1), 'Variant(String, UInt64)'), CAST('a', 'Variant(String, UInt64)')]);

DROP TABLE t_key_dynamic;
DROP TABLE t_plain_key;
DROP TABLE t_key_json;
DROP TABLE t_key_variant_array;
DROP TABLE t_key_variant_types;
