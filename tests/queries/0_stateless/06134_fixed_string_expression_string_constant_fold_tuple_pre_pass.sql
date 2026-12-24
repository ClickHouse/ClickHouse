-- A `FixedString` expression compared with `String` constants: the comparison is zero-padded, so a conjunction of
-- constants that differ only in trailing zero bytes is not a contradiction.
DROP TABLE IF EXISTS t_fs_array;
DROP TABLE IF EXISTS t_fs;

CREATE TABLE t_fs_array (x Array(FixedString(2))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_fs_array VALUES (['a']);
SELECT x = ['a\0'], x = ['a\0\0'] FROM t_fs_array;
SELECT count() FROM t_fs_array WHERE x = ['a\0'] AND x = ['a\0\0'];
SELECT count() FROM t_fs_array WHERE x = ['a\0'] AND x = ['a\0\0'] SETTINGS optimize_redundant_comparisons = 0;
SELECT count() FROM t_fs_array WHERE x = [toFixedString('a', 3)] AND x = ['a'];
SELECT count() FROM t_fs_array WHERE x = ['a\0\0'] OR x = ['b'] OR x = ['c'] SETTINGS optimize_min_equality_disjunction_chain_length = 3;

CREATE TABLE t_fs (x FixedString(2)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_fs VALUES ('a');
SELECT x = 'a\0', x = 'a\0\0' FROM t_fs;
SELECT count() FROM t_fs WHERE x = 'a\0' AND x = 'a\0\0';
SELECT count() FROM t_fs WHERE x = 'a' AND x = toFixedString('a', 3);
SELECT count() FROM t_fs WHERE x = 'a' AND x = 'b';
SELECT count() FROM t_fs WHERE x = 'a\0\0' OR x = 'b' OR x = 'c' SETTINGS optimize_min_equality_disjunction_chain_length = 3;
SELECT count() FROM t_fs WHERE x = 'a' OR x = 'b' OR x = 'c' SETTINGS optimize_min_equality_disjunction_chain_length = 3;

DROP TABLE t_fs_array;
DROP TABLE t_fs;

-- Arrays of tuples with a `FixedString` and a field of the same type on both sides are decided as equal at once
-- when they are equal after the cast; the result is the same as element by element.
SELECT countIf(arrayResize([tuple(toString(number % 2), toUInt8(1))], 100) = arrayResize([tuple(toFixedString('0', 1), toUInt8(1))], 100)) FROM numbers(10);
SELECT countIf(arrayResize([tuple(toString(number % 2), toUInt8(1))], 100) < arrayResize([tuple(toFixedString('0', 1), toUInt8(1))], 100)) FROM numbers(10);
SELECT [tuple('a', 1)] = [tuple(toFixedString('a', 2), 1)], [tuple('a', 1)] = [tuple(toFixedString('a', 2), 2)], [tuple('a', 1)] < [tuple(toFixedString('a', 2), 2)];
SELECT [tuple('a', nan)] = [tuple(toFixedString('a', 2), nan)], [tuple('a', nan), tuple('b', 1)] = [tuple(toFixedString('a', 2), nan), tuple(toFixedString('c', 2), 1)];
SELECT [tuple('a', 1::UInt64)] = [tuple(toFixedString('a', 2), 1::Float64)], [tuple('a', 18446744073709551615::UInt64)] = [tuple(toFixedString('a', 2), 18446744073709551616::Float64)];
