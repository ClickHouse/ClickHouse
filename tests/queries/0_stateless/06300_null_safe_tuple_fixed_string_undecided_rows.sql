-- The null-safe comparison of tuples with a `FixedString` element compares the later elements
-- only in the rows that the earlier elements left undecided. Check the result in mixed rows.

DROP TABLE IF EXISTS t_null_safe_tuple;
CREATE TABLE t_null_safe_tuple
(
    id UInt64,
    l Nullable(Tuple(FixedString(2), String, FixedString(3))),
    r Nullable(Tuple(String, String, String))
) ENGINE = Memory;

INSERT INTO t_null_safe_tuple VALUES
    (1, ('a', 'x', 'b'), ('a', 'x', 'b')),
    (2, ('a', 'x', 'b'), ('c', 'x', 'b')),
    (3, ('a', 'x', 'b'), ('a', 'y', 'b')),
    (4, ('a', 'x', 'b'), ('a', 'x', 'c')),
    (5, NULL, ('a', 'x', 'b')),
    (6, ('a', 'x', 'b'), NULL),
    (7, NULL, NULL),
    (8, ('ab', '', 'abc'), ('ab', '', 'abc')),
    (9, ('a', 'x', 'b'), ('a\0', 'x', 'b'));

SELECT id, isNotDistinctFrom(l, r), isDistinctFrom(l, r) FROM t_null_safe_tuple ORDER BY id;

SELECT 'const';
SELECT id, isNotDistinctFrom(l, ('a', 'x', 'b')), isNotDistinctFrom(tuple(toFixedString('a', 2), 'x', toFixedString('b', 3)), r)
FROM t_null_safe_tuple ORDER BY id;

DROP TABLE t_null_safe_tuple;
