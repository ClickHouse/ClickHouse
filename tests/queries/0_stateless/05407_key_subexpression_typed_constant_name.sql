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

-- A filter constant whose name is not a literal (a one-element tuple, a long array) keeps its name,
-- so it still matches the expression of a skip index.
DROP TABLE IF EXISTS t_key_skip_index;
CREATE TABLE t_key_skip_index (x UInt64,
    INDEX idx_bloom cityHash64(x, tuple(1)) TYPE bloom_filter GRANULARITY 1,
    INDEX idx_set cityHash64(x, tuple(2)) TYPE set(0) GRANULARITY 1,
    INDEX idx_tuple_type concat(toString(x), tuple(0)) TYPE set(0) GRANULARITY 1,
    INDEX idx_array cityHash64(x, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100]) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1;
INSERT INTO t_key_skip_index SELECT number FROM numbers(1000);

SELECT x FROM t_key_skip_index WHERE cityHash64(x, tuple(1)) = cityHash64(toUInt64(7), tuple(1)) SETTINGS force_data_skipping_indices = 'idx_bloom';
SELECT x FROM t_key_skip_index WHERE cityHash64(x, tuple(2)) = cityHash64(toUInt64(7), tuple(2)) SETTINGS force_data_skipping_indices = 'idx_set';
-- An array with more than 100 elements is named by the hash of its value, so it does not have to match the index, but the result is right.
SELECT x FROM t_key_skip_index WHERE cityHash64(x, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100]) = cityHash64(toUInt64(7), range(101));
-- A tuple of another type is named with its type, so it does not match the index over `tuple(0)`.
SELECT x FROM t_key_skip_index WHERE concat(toString(x), tuple(toDate(0))) = concat('7', tuple(toDate(0)));

DROP TABLE t_key_skip_index;
