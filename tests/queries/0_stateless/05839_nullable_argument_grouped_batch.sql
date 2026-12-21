-- Aggregate functions with a Nullable argument under GROUP BY, over blocks of 1000 rows with and without NULLs.
-- Only block 20 (rows 20000-20999) contains NULLs. Key 7 is NULL in every row and occurs only in block 20,
-- key 8 occurs only in block 0, key 9 only in block 30.

SET compile_aggregate_expressions = 0;
SET optimize_injective_functions_in_group_by = 0;

DROP VIEW IF EXISTS tab;
CREATE VIEW tab AS
SELECT
    multiIf(number < 1000 AND number % 2 = 0, 8,
            number BETWEEN 20000 AND 20999 AND number % 10 = 0, 7,
            number BETWEEN 30000 AND 30999 AND number % 3 = 0, 9,
            number % 7) AS k,
    if(number BETWEEN 20000 AND 20999 AND (number % 7 = 0 OR number % 10 = 0), NULL, number + 1) AS v
FROM numbers(40000);

-- A UInt8 key
SELECT toUInt8(k) AS key, sum(v), avg(v), min(v), uniqExact(v), sumCount(v), sumOrNull(v)
FROM tab GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000;

-- A String key
SELECT toString(k) AS key, sum(v), avg(v), min(v), uniqExact(v), sumCount(v), sum(toLowCardinality(v)),
    finalizeAggregation(sumState(v)), sum(toDecimal64(v, 2)), avg(toDecimal64(v, 2))
FROM tab GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000;

-- The rows of the keys that do not fit into max_rows_to_group_by are skipped
SELECT toString(k) AS key, sum(v), avg(v), uniqExact(v)
FROM tab GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1, max_rows_to_group_by = 4, group_by_overflow_mode = 'any',
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, enable_adaptive_aggregator = 0;

-- One state per row
SELECT count(), countIf(isNull(s)), sum(s)
FROM (SELECT initializeAggregation('sum', v) AS s FROM tab)
SETTINGS max_block_size = 1000;

-- Every state receives its rows in order, also with a UInt8 key: deltaSum of an increasing value is max - min.
-- deltaSum is order-dependent, so pin single-level in-memory aggregation on its queries, so that randomized
-- settings cannot merge a key's partial states out of arrival order. Each of the two aggregation splitters is
-- disabled through both of its knobs: two-level by group_by_two_level_threshold (key count) and
-- group_by_two_level_threshold_bytes (size), external group by by max_bytes_before_external_group_by (absolute)
-- and max_bytes_ratio_before_external_group_by (memory fraction)
SELECT toUInt8(k) AS key, deltaSum(toUInt32(v)), max(v) - min(v)
FROM tab GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

DROP VIEW tab;

-- Block 10 (rows 10000-10999) has 13 NULLs, few enough to be added range by range between them: at the first and
-- the last row of the block, in a run of three and every 100 rows. Key 7 is NULL in every row, key 8 occurs only in block 10.
DROP VIEW IF EXISTS tab_few;
CREATE VIEW tab_few AS
SELECT
    multiIf(number BETWEEN 10000 AND 10999 AND number % 100 = 0, 7,
            number BETWEEN 10000 AND 10999 AND number % 100 = 1, 8,
            number % 7) AS k,
    if(number BETWEEN 10000 AND 10999 AND (number % 100 = 0 OR number IN (10501, 10502, 10999)), NULL, number + 1) AS v
FROM numbers(20000);

SELECT toUInt8(k) AS key, sum(v), avg(v), min(v), uniqExact(v), sumOrNull(v), deltaSum(toUInt32(v)), max(v) - min(v)
FROM tab_few GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT toString(k) AS key, sum(v), avg(v), min(v), uniqExact(v), sumOrNull(v), deltaSum(toUInt32(v)), max(v) - min(v)
FROM tab_few GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT toString(k) AS key, sum(v), uniqExact(v)
FROM tab_few GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1, max_rows_to_group_by = 4, group_by_overflow_mode = 'any',
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, enable_adaptive_aggregator = 0;

DROP VIEW tab_few;

-- -Distinct over the ranges between NULLs: in rows 0-9999 one NULL per 20 rows (ranges of 19 rows), in rows 10000-19999
-- one per 200 rows (ranges of 199 rows). The values repeat in the even blocks and are new in the odd blocks.
-- Key 7 occurs from row 5000.
DROP VIEW IF EXISTS tab_distinct;
CREATE VIEW tab_distinct AS
SELECT
    if(number >= 5000 AND number % 7 = 0, 7, number % 7) AS k,
    if(number % if(number < 10000, 20, 200) = 3, NULL, if(intDiv(number, 1000) % 2 = 0, number % 37, number)) AS v
FROM numbers(20000);

SELECT toUInt8(k) AS key, sumDistinct(v), avgDistinct(v), uniqExactDistinct(v), cityHash64(groupArrayDistinct(v)), maxDistinct(toString(v))
FROM tab_distinct GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1;

SELECT toString(k) AS key, sumDistinct(v), avgDistinct(v), uniqExactDistinct(v), cityHash64(groupArrayDistinct(v)), maxDistinct(toString(v))
FROM tab_distinct GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1;

SELECT toString(k) AS key, sumDistinct(v), cityHash64(groupArrayDistinct(v))
FROM tab_distinct GROUP BY key ORDER BY key
SETTINGS max_block_size = 1000, max_threads = 1, max_rows_to_group_by = 4, group_by_overflow_mode = 'any',
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, enable_adaptive_aggregator = 0;

DROP VIEW tab_distinct;
