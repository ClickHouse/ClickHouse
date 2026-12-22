-- Aggregation by one 8-bit key keeps the states in a lookup table and adds the rows with `addBatchLookupTable8`:
-- functions with small states are calculated in temporary tables, the other ones find the states of the rows
-- and add the rows in a batch. The results must be the same as with a wider key.
--
-- Every view calculates the same aggregate functions by the same key of types `UInt8` and `UInt16` with `GROUPING SETS`,
-- and every query prints the number of keys and the number of keys with equal results.
-- The sizes of blocks are different: the rows are added in groups of eight, and the rest of a block is processed separately.

SET max_threads = 1, group_by_use_nulls = 0;

DROP VIEW IF EXISTS key8_small_states;
DROP VIEW IF EXISTS key8_large_states;
DROP VIEW IF EXISTS key8_arena_states;
DROP VIEW IF EXISTS key8_combinators;
DROP VIEW IF EXISTS key8_nullable_arguments;
DROP VIEW IF EXISTS key8_array_arguments;
DROP VIEW IF EXISTS key8_data;

-- `f` has integer values: functions with small states add the rows of a key in another order, which must not change the sums.
CREATE VIEW key8_data AS
SELECT
    toUInt8(cityHash64(number) % 100) AS k8,
    toUInt16(k8) AS k16,
    toUInt64(cityHash64(number, 1) % 1000) AS x,
    toInt32(number % 2001 - 1000) AS i,
    toFloat64(cityHash64(number, 2) % 10000) AS f,
    f / 7 AS g,
    toString(cityHash64(number, 3) % 50) AS s,
    if(number % 3 = 0, NULL, x) AS nx,
    if(number % 100 = 0, NULL, x) AS nx2,
    if(number % 2 = 0, NULL, s) AS ns,
    range(number % 5) AS arr,
    toDateTime(number, 'UTC') AS t,
    number % 3 = 1 AS cond,
    toUInt32(number % 10 + 1) AS w
FROM numbers(20000);

CREATE VIEW key8_small_states AS
SELECT k8, k16,
    (count(), sum(x), sum(i), sum(f), avg(x), avg(f), min(x), max(i), min(f), any(x), anyLast(i),
     groupBitAnd(x), groupBitOr(x), groupBitXor(x), sumWithOverflow(x), sumCount(x), sumKahan(f)) AS r
FROM key8_data GROUP BY GROUPING SETS ((k8), (k16));

CREATE VIEW key8_large_states AS
SELECT k8, k16,
    (uniq(x), uniqExact(x), uniqCombined(x), uniqHLL12(x), uniqUpTo(5)(x), quantile(g), quantileExact(g), quantileTDigest(g),
     quantileTiming(x), quantiles(0.1, 0.9)(g), quantileExactWeighted(x, w), varPop(g), stddevSamp(g), skewPop(g), kurtSamp(g),
     corr(g, f), covarSamp(g, f), avgWeighted(g, w), argMax(x, g), argMin(i, x), deltaSum(x), deltaSumTimestamp(x, t),
     entropy(x % 10), boundingRatio(x, g), simpleLinearRegression(g, f), anyHeavy(x % 3)) AS r
FROM key8_data GROUP BY GROUPING SETS ((k8), (k16));

-- `topK` returns all values, sorted: in a debug build, the elements with equal counts are ordered randomly
-- (`partial_sort` and `nth_element` shuffle the range first), so the top values of two calculations are different.
CREATE VIEW key8_arena_states AS
SELECT k8, k16,
    (groupArray(x), groupArray(3)(s), groupArrayLast(3)(x), groupArraySorted(3)(x), groupUniqArray(x % 7), groupArrayMovingSum(x),
     any(s), anyLast(s), min(s), max(s), argMax(s, x), argMin(x, s), arraySort(topK(100)(x % 10)), arraySort(topK(100)(s)), groupConcat(s),
     sumMap(map(x % 3, x)), windowFunnel(10)(t, cond, x > 500), retention(cond, x > 500), sequenceMatch('(?1)(?2)')(t, cond, x > 500)) AS r
FROM key8_data GROUP BY GROUPING SETS ((k8), (k16));

CREATE VIEW key8_combinators AS
SELECT k8, k16,
    (sumIf(x, cond), countIf(cond), avgIf(f, cond), uniqIf(x, cond), groupArrayIf(x, cond), deltaSumIf(x, cond), argMaxIf(x, i, cond),
     quantileIf(g, cond), sumDistinct(x % 100), groupArrayDistinct(x % 10), uniqDistinct(x), sumDistinctIf(x, cond),
     sumOrNull(x), sumOrDefault(x), minOrNull(s), sumOrNullIf(x, cond), finalizeAggregation(sumState(x)),
     finalizeAggregation(uniqState(x)), finalizeAggregation(groupArrayState(x)), finalizeAggregation(sumIfState(x, cond)),
     sumSimpleState(x), anySimpleState(s), maxSimpleState(i), sumResample(0, 1000, 250)(x, x), sumArgMax(x, i), groupArrayArgMin(s, x),
     sumForEach(arr), groupArrayForEach(arr), uniq(toLowCardinality(s)), max(tuple(x, s))) AS r
FROM key8_data GROUP BY GROUPING SETS ((k8), (k16));

-- `nx` has many `NULL` values, and `nx2` has a few: these are different code paths.
CREATE VIEW key8_nullable_arguments AS
SELECT k8, k16,
    (sum(nx), sum(nx2), avg(nx), count(nx), count(nx2), uniq(nx), uniq(nx2), deltaSum(nx), deltaSum(nx2), groupArray(nx), groupArray(nx2),
     any(ns), max(ns), min(nx2), quantileExact(nx), varPop(nx2), corr(nx, f), argMax(nx, x), argMax(x, nx2), sumIf(nx, cond),
     sumIf(x, nx > 500), groupArrayIf(nx, nx2 > 100), sumDistinct(nx), sumOrNull(nx), any_respect_nulls(nx), anyLast_respect_nulls(ns),
     sum(toNullable(x)), deltaSum(toNullable(x)), singleValueOrNull(nx)) AS r
FROM key8_data GROUP BY GROUPING SETS ((k8), (k16));

-- With the `-Array` combinator, the lookup table is not used.
CREATE VIEW key8_array_arguments AS
SELECT k8, k16, (sumArray(arr), uniqArray(arr), groupArrayArray(arr), sumArrayIf(arr, cond), sum(x), groupArray(i)) AS r
FROM key8_data GROUP BY GROUPING SETS ((k8), (k16));

SELECT 'small states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_small_states GROUP BY k) SETTINGS max_block_size = 7;
SELECT 'small states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_small_states GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'small states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_small_states GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'large states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_large_states GROUP BY k) SETTINGS max_block_size = 7;
SELECT 'large states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_large_states GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'large states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_large_states GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'arena states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_arena_states GROUP BY k) SETTINGS max_block_size = 7;
SELECT 'arena states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_arena_states GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'arena states', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_arena_states GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'combinators', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_combinators GROUP BY k) SETTINGS max_block_size = 7;
SELECT 'combinators', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_combinators GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'combinators', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_combinators GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'nullable arguments', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_nullable_arguments GROUP BY k) SETTINGS max_block_size = 7;
SELECT 'nullable arguments', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_nullable_arguments GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'nullable arguments', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_nullable_arguments GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'array arguments', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_array_arguments GROUP BY k) SETTINGS max_block_size = 7;
SELECT 'array arguments', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_array_arguments GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'array arguments', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_array_arguments GROUP BY k) SETTINGS max_block_size = 65409;

-- The results themselves, for one key.
SELECT r FROM key8_small_states WHERE k8 = 42 SETTINGS max_block_size = 1003;
SELECT r FROM key8_nullable_arguments WHERE k8 = 42 SETTINGS max_block_size = 1003 FORMAT Vertical;

DROP VIEW key8_small_states;
DROP VIEW key8_large_states;
DROP VIEW key8_arena_states;
DROP VIEW key8_combinators;
DROP VIEW key8_nullable_arguments;
DROP VIEW key8_array_arguments;
DROP VIEW key8_data;
