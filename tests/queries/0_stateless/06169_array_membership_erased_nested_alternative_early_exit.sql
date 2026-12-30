-- `has` and `indexOf` over erased elements whose single alternative erases again inside, such as a
-- `Tuple(Dynamic)` held by a `Dynamic`, and over blocks mixing such alternatives, are searched in
-- windows that stop at the first match. The answers must not depend on that: `countEqual` evaluates
-- every element, so it is the reference for `has`.

SET allow_experimental_dynamic_type = 1;

DROP TABLE IF EXISTS t_nested_single;
DROP TABLE IF EXISTS t_nested_mixed;
DROP TABLE IF EXISTS t_nullable_mixed;
DROP TABLE IF EXISTS t_nested_in_row;

-- One alternative, `Tuple(Dynamic)`, holding `UInt64` values. Matches at the first, a middle and the
-- last position, and none.
CREATE TABLE t_nested_single (id UInt64, a Array(Dynamic), n Dynamic) ENGINE = Memory;
INSERT INTO t_nested_single
SELECT number,
       arrayMap(x -> tuple(x::Dynamic)::Dynamic, range(number % 7 + 1)),
       tuple(multiIf(number % 4 = 0, 0, number % 4 = 1, intDiv(number % 7 + 1, 2), number % 4 = 2, number % 7, 100)::UInt64::Dynamic)::Dynamic
FROM numbers(40);

SELECT 'single', id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_nested_single ORDER BY id;
SELECT 'single consistent', countIf(has(a, n) != (countEqual(a, n) > 0)) FROM t_nested_single;

-- Rows of `Tuple(Dynamic)` and rows of plain `UInt64` in the same block.
CREATE TABLE t_nested_mixed (id UInt64, a Array(Dynamic), n Dynamic) ENGINE = Memory;
INSERT INTO t_nested_mixed
SELECT number,
       if(number % 2, arrayMap(x -> tuple(x::Dynamic)::Dynamic, range(number % 5 + 1)), arrayMap(x -> x::Dynamic, range(number % 5 + 1))),
       if(number % 2, tuple((number % 3)::UInt64::Dynamic)::Dynamic, (number % 3)::UInt64::Dynamic)
FROM numbers(30);

SELECT 'mixed', id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_nested_mixed ORDER BY id;
SELECT 'mixed consistent', countIf(has(a, n) != (countEqual(a, n) > 0)) FROM t_nested_mixed;

-- `Nullable(Tuple(Dynamic))` elements whose alternative differs between rows, with NULL elements.
CREATE TABLE t_nullable_mixed (id UInt64, a Array(Nullable(Tuple(Dynamic))), n Tuple(Dynamic)) ENGINE = Memory;
INSERT INTO t_nullable_mixed
SELECT number,
       arrayMap(x -> if(x = 1, NULL, tuple(if(number % 2, x::Dynamic, toString(x)::Dynamic))::Nullable(Tuple(Dynamic))), range(number % 4 + 1)),
       tuple(if(number % 2, (number % 3)::UInt64::Dynamic, toString(number % 3)::Dynamic))
FROM numbers(24);

SELECT 'nullable', id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_nullable_mixed ORDER BY id;
SELECT 'nullable consistent', countIf(has(a, n) != (countEqual(a, n) > 0)) FROM t_nullable_mixed;

-- A constant array of `Tuple(Dynamic)` against needles of several alternatives, more rows than one batch
-- holds. The `String` needles cannot be compared with the numbers by `equals` and keep the answer of the
-- existing dispatch.
SELECT 'const', number % 4 AS kind, sum(has(c, n)), sum(indexOf(c, n)), sum(countEqual(c, n))
FROM
(
    SELECT number,
           arrayMap(x -> tuple(x::Dynamic), range(1000)) AS c,
           tuple(multiIf(number % 4 = 0, (number % 1000)::UInt64::Dynamic, number % 4 = 1, (number % 1000)::Int32::Dynamic,
                         number % 4 = 2, toString(number % 1000)::Dynamic, NULL::Dynamic)) AS n
    FROM numbers(300)
)
GROUP BY kind ORDER BY kind;

-- `Tuple(Dynamic)` elements whose fields hold two alternatives in row 0, one in row 1, and one next to a
-- NULL element in row 2: only the last two are compared with `equals`.
CREATE TABLE t_nested_in_row (id UInt8, a Array(Dynamic), n Dynamic) ENGINE = Memory;
INSERT INTO t_nested_in_row
SELECT number,
       [if(number = 2, NULL, tuple(1::UInt8::Dynamic)::Dynamic),
        tuple(if(number = 1, 7::UInt8::Dynamic, 7::Int64::Dynamic))::Dynamic],
       tuple(7::UInt16::Dynamic)::Dynamic
FROM numbers(3);

SELECT 'in row', id, has(a, n), indexOf(a, n), countEqual(a, n) FROM t_nested_in_row ORDER BY id;

DROP TABLE t_nested_single;
DROP TABLE t_nested_mixed;
DROP TABLE t_nullable_mixed;
DROP TABLE t_nested_in_row;
