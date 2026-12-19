-- `has` and `indexOf` over arrays of a Tuple wrapping erased positions, each holding one alternative,
-- take the window search that stops at a row's first match. Each answer is checked against the
-- expected position, with Nullable tuples and NULL positions, and with a position of several
-- alternatives, which the window search must leave to the general path.

SET allow_experimental_dynamic_type = 1;
SET allow_experimental_variant_type = 1;

DROP TABLE IF EXISTS t_erased_tuple;
CREATE TABLE t_erased_tuple (n UInt64, a Array(Tuple(Dynamic)), b Array(Tuple(Dynamic, UInt64)), c Array(Nullable(Tuple(Dynamic))), m Array(Tuple(Dynamic))) ENGINE = Memory;
INSERT INTO t_erased_tuple SELECT
    number,
    arrayMap(x -> tuple(x::Dynamic), range(number % 50)),
    arrayMap(x -> tuple(x::Dynamic, x * 2), range(number % 50)),
    arrayMap(x -> if(x % 7 = 3, NULL, tuple(if(x % 11 = 5, NULL, x::Dynamic))), range(number % 50)),
    arrayMap(x -> tuple(if(x % 2 = 0, x::Dynamic, x::Float64::Dynamic)), range(number % 50))
FROM numbers(5000);

SELECT 'Tuple(Dynamic), needle per row',
    countIf(has(a, tuple((n % 60)::Dynamic)) != (n % 60 < n % 50)),
    countIf(indexOf(a, tuple((n % 60)::Dynamic)) != if(n % 60 < n % 50, n % 60 + 1, 0))
FROM t_erased_tuple;

SELECT 'Tuple(Dynamic), constant needle',
    countIf(has(a, tuple(0::UInt64::Dynamic)) != (n % 50 > 0)),
    countIf(indexOf(a, tuple(7::UInt64::Dynamic)) != if(n % 50 > 7, 8, 0)),
    sum(has(a, tuple(0::UInt64::Dynamic)))
FROM t_erased_tuple;

SELECT 'Tuple(Dynamic, UInt64)',
    countIf(has(b, tuple((n % 60)::Dynamic, (n % 60) * 2)) != (n % 60 < n % 50)),
    countIf(indexOf(b, tuple((n % 60)::Dynamic, (n % 60) * 2)) != if(n % 60 < n % 50, n % 60 + 1, 0)),
    countIf(has(b, tuple((n % 60)::Dynamic, (n % 60) * 2 + 1)))
FROM t_erased_tuple;

SELECT 'Nullable(Tuple(Dynamic))',
    countIf(indexOf(c, tuple((n % 60)::Dynamic))
        != if(n % 60 < n % 50 AND (n % 60) % 7 != 3 AND (n % 60) % 11 != 5, n % 60 + 1, 0)),
    countIf(indexOf(c, NULL) != if(n % 50 > 3, 4, 0)),
    countIf(indexOf(c, tuple(NULL::Dynamic)) != if(n % 50 > 5, 6, 0))
FROM t_erased_tuple;

SELECT 'Tuple(Dynamic) of several alternatives',
    countIf(indexOf(m, tuple(if((n % 60) % 2 = 0, (n % 60)::Dynamic, (n % 60)::Float64::Dynamic)))
        != if(n % 60 < n % 50, n % 60 + 1, 0))
FROM t_erased_tuple;

DROP TABLE t_erased_tuple;

-- Every row holds one alternative, but rows of the same block hold different ones: the rows are
-- grouped by alternative and each group is searched in windows.
DROP TABLE IF EXISTS t_erased_tuple_rows;
CREATE TABLE t_erased_tuple_rows (n UInt64, a Array(Tuple(Dynamic)), c Array(Nullable(Tuple(Dynamic)))) ENGINE = Memory;
INSERT INTO t_erased_tuple_rows SELECT
    number,
    arrayMap(x -> tuple(if(number % 2, x::UInt64::Dynamic, x::Int64::Dynamic)), range(number % 50)),
    arrayMap(x -> if(x % 7 = 3, NULL, tuple(if(number % 2, x::UInt64::Dynamic, x::Int64::Dynamic))), range(number % 50))
FROM numbers(5000);

SELECT 'Tuple(Dynamic), one alternative per row',
    countIf(has(a, tuple(if(n % 2, (n % 60)::UInt64::Dynamic, (n % 60)::Int64::Dynamic))) != (n % 60 < n % 50)),
    countIf(indexOf(a, tuple(if(n % 2, (n % 60)::UInt64::Dynamic, (n % 60)::Int64::Dynamic))) != if(n % 60 < n % 50, n % 60 + 1, 0))
FROM t_erased_tuple_rows;

SELECT 'Nullable(Tuple(Dynamic)), one alternative per row',
    countIf(indexOf(c, tuple(if(n % 2, (n % 60)::UInt64::Dynamic, (n % 60)::Int64::Dynamic)))
        != if(n % 60 < n % 50 AND (n % 60) % 7 != 3, n % 60 + 1, 0)),
    countIf(indexOf(c, NULL) != if(n % 50 > 3, 4, 0))
FROM t_erased_tuple_rows;

DROP TABLE t_erased_tuple_rows;
