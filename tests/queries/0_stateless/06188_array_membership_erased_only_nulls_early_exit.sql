-- `has` and `indexOf` over arrays whose erased positions hold only NULLs take the window search that
-- stops at a row's first match, as every subset of such a column holds only NULLs too. Each answer
-- is checked against the expected position, also through a `Dynamic` holding `Tuple(Dynamic)`.

SET allow_experimental_dynamic_type = 1;

DROP TABLE IF EXISTS t_erased_only_nulls;
CREATE TABLE t_erased_only_nulls (n UInt64, a Array(Tuple(Dynamic)), d Array(Dynamic)) ENGINE = Memory;
INSERT INTO t_erased_only_nulls SELECT
    number,
    arrayMap(x -> tuple(NULL::Dynamic), range(number % 20)),
    arrayMap(x -> tuple(NULL::Dynamic)::Tuple(Dynamic)::Dynamic, range(number % 20))
FROM numbers(1000);

SELECT 'Tuple(Dynamic) of NULLs',
    countIf(has(a, tuple(NULL::Dynamic)) != (n % 20 > 0)),
    countIf(indexOf(a, tuple(NULL::Dynamic)) != (n % 20 > 0)),
    countIf(countEqual(a, tuple(NULL::Dynamic)) != n % 20),
    countIf(has(a, tuple(1::Dynamic))),
    countIf(indexOf(a, tuple(1::Dynamic)) != 0)
FROM t_erased_only_nulls;

SELECT 'Dynamic holding Tuple(Dynamic) of NULLs',
    countIf(has(d, tuple(NULL::Dynamic)::Tuple(Dynamic)::Dynamic) != (n % 20 > 0)),
    countIf(indexOf(d, tuple(NULL::Dynamic)::Tuple(Dynamic)::Dynamic) != (n % 20 > 0)),
    countIf(has(d, tuple(1::Dynamic)::Tuple(Dynamic)::Dynamic))
FROM t_erased_only_nulls;

SELECT 'Tuple(Dynamic) of NULLs, needle per row',
    countIf(has(a, tuple(if(n % 2 = 0, NULL, n)::Dynamic)) != (n % 2 = 0 AND n % 20 > 0)),
    countIf(indexOf(a, tuple(if(n % 2 = 0, NULL, n)::Dynamic)) != (n % 2 = 0 AND n % 20 > 0))
FROM t_erased_only_nulls;

DROP TABLE t_erased_only_nulls;
