-- `has` and `indexOf` of a constant array searched in windows when the needles hold several
-- alternatives, or when the array erases nothing and only the needle does. Every row count below
-- exceeds a batch, and each answer is checked against the expected position.

SET allow_experimental_dynamic_type = 1;

DROP TABLE IF EXISTS t_erased_mixed_needles;
CREATE TABLE t_erased_mixed_needles (v UInt64, d Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_erased_mixed_needles SELECT
    (number * 7) % 1200 AS v,
    multiIf(number % 5 = 0, NULL::Dynamic, number % 5 = 1, v::Int64::Dynamic, number % 5 = 2, v::Float64::Dynamic, v::UInt64::Dynamic)
FROM numbers(20000);

SELECT 'Dynamic array, mixed needles',
    countIf(has(CAST(range(1000::UInt64), 'Array(Dynamic)'), d) != (d IS NOT NULL AND v < 1000)),
    countIf(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), d) != if(d IS NOT NULL AND v < 1000, v + 1, 0)),
    sum(has(CAST(range(1000::UInt64), 'Array(Dynamic)'), d))
FROM t_erased_mixed_needles;

SELECT 'plain array, mixed needles',
    countIf(has(range(1000::UInt64), d) != (d IS NOT NULL AND v < 1000)),
    countIf(indexOf(range(1000::UInt64), d) != if(d IS NOT NULL AND v < 1000, v + 1, 0)),
    sum(indexOf(range(1000::UInt64), d) > 0)
FROM t_erased_mixed_needles;

SELECT 'plain array, one alternative',
    countIf(has(range(1000::UInt64), v::Int64::Dynamic) != (v < 1000)),
    countIf(indexOf(range(1000::UInt64), v::Int64::Dynamic) != if(v < 1000, v + 1, 0))
FROM t_erased_mixed_needles;

SELECT 'small blocks',
    countIf(indexOf(CAST(range(1000::UInt64), 'Array(Dynamic)'), d) != if(d IS NOT NULL AND v < 1000, v + 1, 0)),
    countIf(indexOf(range(1000::UInt64), d) != if(d IS NOT NULL AND v < 1000, v + 1, 0))
FROM t_erased_mixed_needles SETTINGS max_block_size = 777;

DROP TABLE t_erased_mixed_needles;
