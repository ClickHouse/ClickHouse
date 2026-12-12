-- The conversion of a `FixedString` path of `JSON` to `String` keeps the zero padding, as the parser of the
-- fallback conversion does, whatever `cast_fixed_string_to_string_strip_trailing_zeros` is.
SELECT hex(toString(CAST(CAST('{"p":"a"}' AS JSON(p FixedString(2))) AS JSON(p String)).p))
SETTINGS cast_fixed_string_to_string_strip_trailing_zeros = 1;
SELECT hex(toString(CAST(CAST('{"p":"a"}' AS JSON(p FixedString(2))) AS JSON(p String)).p))
SETTINGS cast_fixed_string_to_string_strip_trailing_zeros = 1, json_use_optimized_type_conversion = 0;
SELECT hex(toString(CAST(CAST('{"p":"a"}' AS JSON(p FixedString(2))) AS JSON(p String)).p))
SETTINGS cast_fixed_string_to_string_strip_trailing_zeros = 0;

-- Arrays whose `FixedString` elements are the same on both sides stay a join key when only another element differs.
DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;
DROP TABLE IF EXISTS t_right_string;
CREATE TABLE t_left (k Array(Tuple(FixedString(2), UInt8))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_right (k Array(Tuple(FixedString(2), UInt16))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_right_string (k Array(Tuple(String, UInt8))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_left VALUES ([('a', 1)]), ([('b', 2)]);
INSERT INTO t_right VALUES ([('a', 1)]), ([('b', 3)]);
INSERT INTO t_right_string VALUES ([('a\0', 1)]), ([('b', 2)]);

SELECT l.k, r.k FROM t_left AS l LEFT ALL JOIN t_right AS r ON l.k = r.k ORDER BY l.k
SETTINGS join_algorithm = 'hash', allow_block_nested_loop_join = 0;

-- A `FixedString` against a `String` is compared zero-padded, so it is not a join key.
SELECT l.k, r.k FROM t_left AS l LEFT ALL JOIN t_right_string AS r ON l.k = r.k ORDER BY l.k
SETTINGS join_algorithm = 'hash';

DROP TABLE t_left;
DROP TABLE t_right;
DROP TABLE t_right_string;
