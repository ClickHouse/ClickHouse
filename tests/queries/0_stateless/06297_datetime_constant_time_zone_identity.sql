-- Two date-time constants with the same value in different time zones are different expressions:
-- a date or time function reads the time zone from the type, so no optimization may substitute one
-- for the other. Epoch 0 is hour 0 in UTC and hour 9 in Asia/Tokyo.

DROP TABLE IF EXISTS tz_identity;
CREATE TABLE tz_identity (x UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tz_identity VALUES (0);

SELECT 'and of two true terms',
    toHour(toDateTime(0, 'UTC') + x) = 0,
    toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9,
    (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

SELECT 'and of a true and a false term',
    (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) = 0)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

SELECT 'chain of inequalities',
    (toHour(toDateTime(0, 'UTC') + x) != 5)
    AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) != 9)
    AND (toHour(toDateTime(0, 'UTC') + x) != 7)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_min_inequality_conjunction_chain_length = 3;

SELECT 'sub-second precision',
    (toHour(toDateTime64(0, 3, 'UTC') + x) = 0) AND (toHour(toDateTime64(0, 3, 'Asia/Tokyo') + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

-- The two keys differ by a rotation, so the row order is the same either way and only the plan can tell.
SELECT 'two distinct sort keys', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toHour(toDateTime(0, 'UTC') + x), toHour(toDateTime(0, 'Asia/Tokyo') + x)
) WHERE explain ILIKE '%SORT id%';

SELECT 'filter over filter', count()
FROM (SELECT x FROM tz_identity WHERE toHour(toDateTime(0, 'UTC') + x) = 0)
WHERE toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9
SETTINGS query_plan_merge_expressions = 1, query_plan_merge_filters = 1;

SELECT 'over a table', count() FROM tz_identity
WHERE toHour(toDateTime(0, 'UTC') + x) = 0 AND toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9;

-- 860400 is 1970-01-10 in UTC and 1970-01-11 in Asia/Tokyo.
SELECT 'in sets',
    d IN (toDateTime(860400, 'UTC')),
    d IN (toDateTime(860400, 'Asia/Tokyo'))
FROM (SELECT materialize(toDate(9)) AS d);

-- Aggregate states over types that differ only in the time zone of an argument type are distinct sets too.
-- Without the alias, the generated column names contain the time zones and already keep the subqueries apart.
SELECT 'in sets over aggregate states',
    materialize(toDate(9)) IN (
        SELECT toDate(finalizeAggregation(arrayElement(
            [initializeAggregation('minState', toDateTime(860400, 'UTC'))], number + 1))) AS k FROM numbers(1)),
    materialize(toDate(9)) IN (
        SELECT toDate(finalizeAggregation(arrayElement(
            [initializeAggregation('minState', toDateTime(860400, 'Asia/Tokyo'))], number + 1))) AS k FROM numbers(1)),
    materialize(toDate(9)) IN (
        SELECT toDate(finalizeAggregation(arrayElement(
            [initializeAggregation('minState', toDateTime64(860400, 3, 'UTC'))], number + 1))) AS k FROM numbers(1)),
    materialize(toDate(9)) IN (
        SELECT toDate(finalizeAggregation(arrayElement(
            [initializeAggregation('minState', toDateTime64(860400, 3, 'Asia/Tokyo'))], number + 1))) AS k FROM numbers(1));

-- The hashes of the two constants differ, so the GROUP BY key is searched for by comparing the constants.
SELECT grouping(toDateTime(0, 'Asia/Tokyo')) FROM numbers(2) GROUP BY GROUPING SETS ((toDateTime(0, 'UTC')), ()); -- { serverError BAD_ARGUMENTS }
SELECT 'group by key with a bool', grouping((true, toDateTime(0, 'UTC'))) AS g
FROM numbers(2) GROUP BY GROUPING SETS (((toUInt8(1), toDateTime(0, 'UTC'))), ()) ORDER BY g;

-- The same expressions in one zone are still one expression.
SELECT 'contradiction in one zone',
    (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'UTC') + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

SELECT 'repeated sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toHour(toDateTime(0, 'UTC') + x), toHour(toDateTime(0, 'UTC') + x)
) WHERE explain ILIKE '%SORT id%';

SELECT 'group by', toHour(toDateTime(0, 'UTC') + x)
FROM (SELECT materialize(0)::UInt32 AS x)
GROUP BY toHour(toDateTime(0, 'UTC') + x);

DROP TABLE tz_identity;
