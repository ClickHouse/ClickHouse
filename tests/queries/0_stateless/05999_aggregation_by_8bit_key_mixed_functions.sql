-- Aggregation by one 8-bit key keeps the states in a lookup table. A few aggregate functions with small states
-- (`sum`, `count`, `avg`, `min`, `max`, `any`, `deltaSum`, ...) have `addBatchLookupTable8` and add the rows to temporary tables of states.
-- The other functions get the states of the rows, which are found once for all of them.
-- Both kinds can be in one query in any order, and the states of a key are created by the function that sees the key first.
-- The results must be the same as with a wider key.
--
-- Every view calculates the same aggregate functions by the same key of types `UInt8` and `UInt16` with `GROUPING SETS`,
-- and every query prints the number of keys and the number of keys with equal results.

SET max_threads = 1, group_by_use_nulls = 0;

DROP VIEW IF EXISTS key8_only_with_lookup_table;
DROP VIEW IF EXISTS key8_only_without_lookup_table;
DROP VIEW IF EXISTS key8_without_lookup_table_first;
DROP VIEW IF EXISTS key8_with_lookup_table_first;
DROP VIEW IF EXISTS key8_nested_functions;
DROP VIEW IF EXISTS key8_mixed_data;

-- The key has all 256 values, and new values appear until the row 4096, so the states are created in many blocks.
-- `f` has integer values: the functions with the lookup table add the rows of a key in another order, which must not change the sums.
CREATE VIEW key8_mixed_data AS
SELECT
    toUInt8(least(intDiv(number, 16), cityHash64(number) % 256)) AS k8,
    toUInt16(k8) AS k16,
    toUInt64(cityHash64(number, 1) % 1000) AS x,
    toFloat64(cityHash64(number, 2) % 10000) AS f,
    toString(cityHash64(number, 3) % 50) AS s,
    if(number % 3 = 0, NULL, x) AS nx,
    toUInt32(number % 10 + 1) AS w,
    number % 3 = 1 AS cond,
    if(number % 7 = 0, NULL, x)::Dynamic AS d
FROM numbers(10000);

CREATE VIEW key8_only_with_lookup_table AS
SELECT k8, k16,
    (count(), sum(x), sum(f), avg(x), avg(f), min(x), max(f), any(x), anyLast(x), sumKahan(f), sumWithOverflow(x), sumCount(x), count(nx),
     deltaSum(w), groupBitOr(x), groupBitAnd(x), groupBitXor(x)) AS r
FROM key8_mixed_data GROUP BY GROUPING SETS ((k8), (k16));

-- With large states, with states of medium size, with memory in the arena, with combinators,
-- and the functions with small states that are not worth their own code for the lookup table.
CREATE VIEW key8_only_without_lookup_table AS
SELECT k8, k16,
    (uniq(x), uniqExact(x), quantileExact(f), varPop(f), corr(f, x), groupArray(x), any(s), max(s), argMax(x, f),
     argMin(toUInt8(x % 200), toUInt8(w)), avgWeighted(f, w), deltaSum(x), uniqUpTo(3)(x), deltaSumTimestamp(x, w),
     sumIf(x, cond), countIf(cond), sum(nx), avg(nx), sumDistinctIf(x % 10, cond), sumOrNull(x), finalizeAggregation(sumState(x))) AS r
FROM key8_mixed_data GROUP BY GROUPING SETS ((k8), (k16));

CREATE VIEW key8_without_lookup_table_first AS
SELECT k8, k16, (uniq(x), sum(x), groupArray(x), avg(f), any(s), count(), varPop(f), max(x)) AS r
FROM key8_mixed_data GROUP BY GROUPING SETS ((k8), (k16));

CREATE VIEW key8_with_lookup_table_first AS
SELECT k8, k16, (sum(x), uniq(x), max(f), quantileExact(f), count(), groupArray(3)(s), any(x), sum(nx)) AS r
FROM key8_mixed_data GROUP BY GROUPING SETS ((k8), (k16));

-- The combinators that pass the lookup table to the nested function, if it has the method:
-- `-SimpleState`, `-Tuple` (only if all nested functions have it), and the adapter for arguments with `NULL` inside (`Dynamic`).
-- And `-Distinct`, which finds the states of the rows in the lookup table by itself.
CREATE VIEW key8_nested_functions AS
SELECT k8, k16,
    (sumSimpleState(x), maxSimpleState(f), anySimpleState(s), sumTuple((x, f)), anyTuple((x, s)), uniqTuple((x, s)),
     avgTuple((x, f)), count(d), uniq(d), any(d), sumDistinct(x % 10), uniqDistinct(s)) AS r
FROM key8_mixed_data GROUP BY GROUPING SETS ((k8), (k16));

SELECT 'only with the lookup table', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_only_with_lookup_table GROUP BY k) SETTINGS max_block_size = 3;
SELECT 'only with the lookup table', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_only_with_lookup_table GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'only with the lookup table', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_only_with_lookup_table GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'only without the lookup table', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_only_without_lookup_table GROUP BY k) SETTINGS max_block_size = 3;
SELECT 'only without the lookup table', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_only_without_lookup_table GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'only without the lookup table', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_only_without_lookup_table GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'without the lookup table first', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_without_lookup_table_first GROUP BY k) SETTINGS max_block_size = 3;
SELECT 'without the lookup table first', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_without_lookup_table_first GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'without the lookup table first', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_without_lookup_table_first GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'with the lookup table first', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_with_lookup_table_first GROUP BY k) SETTINGS max_block_size = 3;
SELECT 'with the lookup table first', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_with_lookup_table_first GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'with the lookup table first', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_with_lookup_table_first GROUP BY k) SETTINGS max_block_size = 65409;

SELECT 'nested functions', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_nested_functions GROUP BY k) SETTINGS max_block_size = 3;
SELECT 'nested functions', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_nested_functions GROUP BY k) SETTINGS max_block_size = 1003;
SELECT 'nested functions', count(), countIf(c = 2 AND u = 1) FROM (SELECT k8 + k16 AS k, count() AS c, uniqExact(toString(r)) AS u FROM key8_nested_functions GROUP BY k) SETTINGS max_block_size = 65409;

-- The results themselves, for one key.
SELECT r FROM key8_with_lookup_table_first WHERE k8 = 200 SETTINGS max_block_size = 1003 FORMAT Vertical;
SELECT r FROM key8_nested_functions WHERE k8 = 200 SETTINGS max_block_size = 1003 FORMAT Vertical;

-- A block without rows after the filter, and a key that is constant in every block.
SELECT k8, sum(x), uniq(x) FROM key8_mixed_data WHERE x > 5000 GROUP BY k8;
SELECT k, sum(x), uniq(x), count() FROM (SELECT materialize(toUInt8(7)) AS k, x FROM key8_mixed_data) GROUP BY k;

-- Blocks where all rows have the same key (there is one state for all rows of such a block) and blocks with two keys.
SELECT k, uniq(x), round(varPop(f)), groupArraySorted(3)(x), sumDistinctIf(x % 10, cond), max(s)
FROM (SELECT toUInt8(intDiv(number, 2500)) AS k, cityHash64(number, 1) % 1000 AS x, toFloat64(cityHash64(number, 2) % 10000) AS f,
    toString(cityHash64(number, 3) % 50) AS s, number % 3 = 1 AS cond FROM numbers(10000))
GROUP BY k ORDER BY k SETTINGS max_block_size = 1000;
SELECT k, uniq(x), round(varPop(f)), groupArraySorted(3)(x), sumDistinctIf(x % 10, cond), max(s)
FROM (SELECT toUInt16(intDiv(number, 2500)) AS k, cityHash64(number, 1) % 1000 AS x, toFloat64(cityHash64(number, 2) % 10000) AS f,
    toString(cityHash64(number, 3) % 50) AS s, number % 3 = 1 AS cond FROM numbers(10000))
GROUP BY k ORDER BY k SETTINGS max_block_size = 1000;

DROP VIEW key8_only_with_lookup_table;
DROP VIEW key8_only_without_lookup_table;
DROP VIEW key8_without_lookup_table_first;
DROP VIEW key8_with_lookup_table_first;
DROP VIEW key8_nested_functions;
DROP VIEW key8_mixed_data;
