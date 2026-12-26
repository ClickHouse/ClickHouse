-- `has` and `indexOf` of a constant erased array search it in windows and stop at the first match.
-- Every row count below exceeds a batch, and the answers must equal those of the plain array.

SET allow_experimental_dynamic_type = 1, allow_experimental_variant_type = 1;

DROP TABLE IF EXISTS t_erased_const_array;
CREATE TABLE t_erased_const_array (n UInt64, ns Nullable(UInt64), s String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_erased_const_array SELECT (number * 7) % 1200, if(number % 5 = 0, NULL, (number * 7) % 1200), toString((number * 7) % 1200) FROM numbers(20000);

SELECT 'Dynamic, UInt64 needle',
    countIf(has(CAST(range(1000::UInt64), 'Array(Dynamic)'), n) != has(range(1000::UInt64), n)),
    countIf(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), n) != indexOf(range(1000::UInt64), n)),
    countIf(countEqual(CAST(range(1000::UInt64), 'Array(Dynamic)'), n) != countEqual(range(1000::UInt64), n)),
    sum(has(CAST(range(1000::UInt64), 'Array(Dynamic)'), n)),
    sum(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), n))
FROM t_erased_const_array;

SELECT 'Dynamic, repeated elements',
    countIf(indexOf(CAST(arrayMap(x -> x % 300, range(1000::UInt64)), 'Array(Dynamic)'), n) != indexOf(arrayMap(x -> x % 300, range(1000::UInt64)), n))
FROM t_erased_const_array;

SELECT 'Dynamic, Nullable needle',
    countIf(has(CAST(range(1000::UInt64), 'Array(Dynamic)'), ns) != has(range(1000::UInt64), ns)),
    countIf(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), ns) != indexOf(range(1000::UInt64), ns))
FROM t_erased_const_array;

SELECT 'Dynamic, Dynamic needle',
    countIf(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), n::Dynamic) != indexOf(range(1000::UInt64), n))
FROM t_erased_const_array;

SELECT 'Variant, Variant needle',
    countIf(has(CAST(arrayMap(x -> toString(x), range(1000)), 'Array(Variant(String, UInt64))'), s::Variant(String, UInt64)) != has(arrayMap(x -> toString(x), range(1000)), s)),
    countIf(indexOf(CAST(arrayMap(x -> toString(x), range(1000)), 'Array(Variant(String, UInt64))'), s::Variant(String, UInt64)) != indexOf(arrayMap(x -> toString(x), range(1000)), s))
FROM t_erased_const_array;

SELECT 'small blocks',
    countIf(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), n) != indexOf(range(1000::UInt64), n))
FROM t_erased_const_array SETTINGS max_block_size = 777;

DROP TABLE t_erased_const_array;
