-- A NULL tuple keeps a value of another alternative beneath its NULL. It must not stop `has` from
-- matching the only non-NULL element across widths, here and through one more Tuple level.
SET enable_nullable_tuple_type = 1;

WITH nullIf(materialize(tuple('s'::Dynamic)), tuple('s'::Dynamic)) AS z,
     array(z, tuple(1::UInt64::Dynamic)) AS a,
     tuple(1::UInt8::Dynamic) AS needle
SELECT has(a, needle), indexOf(a, needle), countEqual(a, needle), has(arrayFilter(x -> isNotNull(x), a), needle);

WITH nullIf(materialize(tuple(tuple('s'::Dynamic))), tuple(tuple('s'::Dynamic))) AS z,
     array(z, tuple(tuple(1::UInt64::Dynamic))) AS a,
     tuple(tuple(1::UInt8::Dynamic)) AS needle
SELECT has(a, needle), indexOf(a, needle), countEqual(a, needle);

-- The same rows in one block with a row whose elements really mix alternatives: that row keeps the
-- previous answer, the others are decided by their own elements. The NULL is materialized, so it keeps
-- the String alternative beneath it, as above.
SELECT number, has(a, tuple(1::UInt8::Dynamic)), indexOf(a, tuple(1::UInt8::Dynamic))
FROM
(
    SELECT number,
        if(number = 2,
            array(tuple('s'::Dynamic), tuple(1::UInt64::Dynamic)),
            array(nullIf(materialize(tuple('s'::Dynamic)), tuple('s'::Dynamic)), tuple(1::UInt64::Dynamic))) AS a
    FROM numbers(4)
)
ORDER BY number;

-- `has` and `indexOf` over an erased element holding one alternative stop at a row's first match.
-- Matches at, around and beyond every window boundary must agree with the scalar comparison. The
-- values of the first rows repeat every 50 elements, so their first match is below 50; the rows inserted
-- next hold distinct values, and their only match is at index 63 or later, or nowhere.
DROP TABLE IF EXISTS t_erased_early_exit;
CREATE TABLE t_erased_early_exit (id UInt64, a Array(Dynamic), v Array(Variant(UInt64, String)), n Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_erased_early_exit
SELECT number,
    CAST(arrayMap(x -> (x % 50)::UInt64, range(number % 80)), 'Array(Dynamic)'),
    CAST(arrayMap(x -> (x % 50)::UInt64, range(number % 80)), 'Array(Variant(UInt64, String))'),
    if(number % 11 = 0, NULL, (number * 7) % 60)
FROM numbers(2000);
INSERT INTO t_erased_early_exit
SELECT 2000 + number,
    CAST(arrayMap(x -> x::UInt64, range(64 + number % 16)), 'Array(Dynamic)'),
    CAST(arrayMap(x -> x::UInt64, range(64 + number % 16)), 'Array(Variant(UInt64, String))'),
    63 + number % 20
FROM numbers(200);

SELECT 'Dynamic',
    countIf(has(a, n) != arrayExists(x -> x = n, a)),
    countIf(indexOf(a, n) != arrayFirstIndex(x -> x = n, a)),
    countIf(countEqual(a, n) != arrayCount(x -> x = n, a)),
    sum(has(a, n)),
    sum(indexOf(a, n))
FROM t_erased_early_exit WHERE n IS NOT NULL;

SELECT 'Variant',
    countIf(has(v, n::UInt64::Variant(UInt64, String)) != arrayExists(x -> x = n, a)),
    countIf(indexOf(v, n::UInt64::Variant(UInt64, String)) != arrayFirstIndex(x -> x = n, a))
FROM t_erased_early_exit WHERE n IS NOT NULL;

SELECT 'Dynamic needle',
    countIf(has(a, n::Dynamic) != arrayExists(x -> x = n, a)),
    countIf(indexOf(a, n::Dynamic) != arrayFirstIndex(x -> x = n, a))
FROM t_erased_early_exit WHERE n IS NOT NULL;

-- A NULL needle matches no element here, as no element is NULL.
SELECT 'NULL needle', countIf(has(a, n)), countIf(indexOf(a, n) != 0) FROM t_erased_early_exit WHERE n IS NULL;

-- The same rows in blocks of every size give the same answers.
SELECT 'small blocks', sum(has(a, n)), sum(indexOf(a, n)) FROM t_erased_early_exit WHERE n IS NOT NULL SETTINGS max_block_size = 7;

DROP TABLE t_erased_early_exit;

-- A block whose rows hold different alternatives is searched group by group, each group stopping at
-- a row's first match too. Rows of one alternative, of another, all NULL, and empty share the block.
DROP TABLE IF EXISTS t_erased_early_exit_mixed;
CREATE TABLE t_erased_early_exit_mixed (id UInt64, a Array(Dynamic), n Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_erased_early_exit_mixed
SELECT number,
    multiIf(
        number % 4 = 0, CAST(arrayMap(x -> (x % 50)::UInt64, range(number % 80)), 'Array(Dynamic)'),
        number % 4 = 1, CAST(arrayMap(x -> (x % 50)::Int64, range(number % 80)), 'Array(Dynamic)'),
        number % 4 = 2, CAST(arrayMap(x -> if(x % 3 = 0, NULL, (x % 50)::Float64), range(number % 80)), 'Array(Dynamic)'),
        CAST(arrayMap(x -> NULL, range(number % 5)), 'Array(Dynamic)')),
    if(number % 3 = 0, ((number * 7) % 60)::UInt8::Dynamic, ((number * 7) % 60)::Int32::Dynamic)
FROM numbers(2000);

SELECT 'mixed',
    countIf(has(a, n) != arrayExists(x -> x = n, a)),
    countIf(indexOf(a, n) != arrayFirstIndex(x -> x = n, a)),
    countIf(countEqual(a, n) != arrayCount(x -> x = n, a)),
    sum(has(a, n)),
    sum(indexOf(a, n))
FROM t_erased_early_exit_mixed;

SELECT 'mixed, small blocks', sum(has(a, n)), sum(indexOf(a, n)) FROM t_erased_early_exit_mixed SETTINGS max_block_size = 3;
SELECT 'mixed, constant needle', sum(has(a, 7::UInt8)), sum(indexOf(a, 7::UInt8)) FROM t_erased_early_exit_mixed;

-- A row mixing alternatives keeps the previous answer, whichever rows share its block. The elements
-- are cast to `Dynamic` one by one, so row 0 keeps two alternatives, as its type names show.
SELECT 'row mixing alternatives',
    number, arrayMap(x -> dynamicType(x), a), has(a, n), indexOf(a, n)
FROM
(
    SELECT number,
        if(number = 0, [1::UInt64::Dynamic, 2::Int64::Dynamic], [2::Int64::Dynamic, 1::Int64::Dynamic]) AS a,
        1::UInt64::Dynamic AS n
    FROM numbers(2)
)
ORDER BY number;

DROP TABLE t_erased_early_exit_mixed;
