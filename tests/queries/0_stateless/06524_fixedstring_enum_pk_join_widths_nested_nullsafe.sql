-- A `FixedString` constant equals at most one name of an `Enum` key, so the primary key is used.
DROP TABLE IF EXISTS t_enum_key;
CREATE TABLE t_enum_key (e Enum8('a' = 1, 'b' = 2, '1' = 3)) ENGINE = MergeTree ORDER BY e SETTINGS index_granularity = 64;
INSERT INTO t_enum_key SELECT if(number = 0, 'a', 'b') FROM numbers(10000);
INSERT INTO t_enum_key VALUES ('1');

SELECT count() FROM t_enum_key WHERE e = toFixedString('a', 1) SETTINGS force_primary_key = 1;
SELECT count() FROM t_enum_key WHERE e = toFixedString('a', 3) SETTINGS force_primary_key = 1;
SELECT count() FROM t_enum_key WHERE e != toFixedString('b', 2) SETTINGS force_primary_key = 1;
-- The constant is compared by name, not as a number.
SELECT count() FROM t_enum_key WHERE e = toFixedString('3', 1);
SELECT count() FROM t_enum_key WHERE e = toFixedString('1', 2) SETTINGS force_primary_key = 1;
-- The order of the names is not the order of the key.
SELECT count() FROM t_enum_key WHERE e < toFixedString('b', 1);
DROP TABLE t_enum_key;

-- Arrays of `FixedString` of different widths are hash join keys.
DROP TABLE IF EXISTS t_l;
DROP TABLE IF EXISTS t_r;
CREATE TABLE t_l (a Array(FixedString(8))) ENGINE = Memory;
CREATE TABLE t_r (a Array(FixedString(9))) ENGINE = Memory;
INSERT INTO t_l SELECT [toFixedString(toString(number), 8)] FROM numbers(1000);
INSERT INTO t_r SELECT [toFixedString(toString(number), 9)] FROM numbers(1000);
SELECT count() FROM t_l LEFT JOIN t_r ON t_l.a = t_r.a WHERE notEmpty(t_r.a)
SETTINGS join_algorithm = 'hash', allow_block_nested_loop_join = 0, enable_analyzer = 1;
DROP TABLE t_l;
DROP TABLE t_r;

-- A nested tuple of `isNotDistinctFrom` is compared only in the rows that the previous elements left undecided,
-- without copying its later elements.
DROP TABLE IF EXISTS t_nested;
CREATE TABLE t_nested
(
    l Nullable(Tuple(FixedString(1), Tuple(FixedString(1), String))),
    r Nullable(Tuple(String, Tuple(String, String)))
) ENGINE = Memory;
INSERT INTO t_nested
SELECT
    tuple(toFixedString(if(number = 0, 'b', 'a'), 1), tuple(toFixedString('a', 1), concat(toString(number), repeat('x', 1000000)))),
    tuple('a', tuple('b', ''))
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;
SELECT countIf(isNotDistinctFrom(l, r)), countIf(isDistinctFrom(l, r)) FROM t_nested
SETTINGS max_memory_usage = 50000000, max_block_size = 60;
DROP TABLE t_nested;

SELECT isNotDistinctFrom(tuple(toFixedString('a', 2), tuple(toFixedString('b', 3), 'c')), tuple('a', tuple('b', 'c'))),
       isNotDistinctFrom(tuple(toFixedString('a', 2), tuple(toFixedString('b', 3), 'c')), tuple('a', tuple('b', 'd'))),
       isNotDistinctFrom(tuple(toFixedString('a', 2), tuple(toFixedString('b', 3), 'c')), tuple('x', tuple('b', 'c')));
