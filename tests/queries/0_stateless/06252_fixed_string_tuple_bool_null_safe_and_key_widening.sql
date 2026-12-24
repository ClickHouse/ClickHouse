-- A `Bool` element compared with a `UInt8` element is normalized to 0 or 1 in a null-safe comparison of tuples with a `FixedString`.
SELECT isNotDistinctFrom(toNullable(tuple(toFixedString('a', 1), true)), toNullable(tuple(CAST('a' AS Enum8('a' = 1)), toUInt8(2))));
SELECT isDistinctFrom(toNullable(tuple(toFixedString('a', 1), true)), toNullable(tuple(CAST('a' AS Enum8('a' = 1)), toUInt8(2))));
SELECT isNotDistinctFrom(toNullable(tuple(toFixedString('a', 1), tuple(true))), toNullable(tuple(CAST('a' AS Enum8('a' = 1)), tuple(toUInt8(2)))));
SELECT isNotDistinctFrom(toNullable(tuple(toFixedString('a', 1), [true])), toNullable(tuple(CAST('a' AS Enum8('a' = 1)), [toUInt8(2)])));
SELECT isNotDistinctFrom(toNullable(tuple(toFixedString('a', 1), true)), toNullable(tuple(CAST('a' AS Enum8('a' = 1)), toUInt8(0))));

-- The primary key over a tuple with a `FixedString` is used when only another element is widened.
DROP TABLE IF EXISTS t_fs_tuple_key;
CREATE TABLE t_fs_tuple_key (k Tuple(FixedString(2), UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_fs_tuple_key SELECT tuple('a', number) FROM numbers(10000);
SELECT count() FROM t_fs_tuple_key WHERE k = tuple(toFixedString('a', 2), toUInt8(1)) SETTINGS force_primary_key = 1;
SELECT count() FROM t_fs_tuple_key WHERE k = tuple(toFixedString('a', 2), toUInt16(300)) SETTINGS force_primary_key = 1;
-- A `String` element meets the `FixedString` element zero-padded: correct results, the key is not used.
SELECT count() FROM t_fs_tuple_key WHERE k = tuple('a', toUInt8(1));
SELECT count() FROM t_fs_tuple_key WHERE k = tuple('a\0', toUInt8(1));
DROP TABLE t_fs_tuple_key;
