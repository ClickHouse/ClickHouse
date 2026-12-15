-- The setting `aggregate_functions_skip_nan` makes the aggregate functions of a query skip NaN values
-- of floating-point arguments, the same way as NULL values: https://github.com/ClickHouse/ClickHouse/issues/141658

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_skip_nan;

CREATE TABLE t_skip_nan
(
    id UInt32,
    k UInt8,
    x Float64,
    f Float32,
    n Nullable(Float64),
    lc LowCardinality(Float64),
    b BFloat16,
    w UInt8
)
ENGINE = Memory;

-- The group 1 has NaN and other values, the group 2 has only NaN (and NULL), the group 3 has no NaN.
INSERT INTO t_skip_nan VALUES
    (1, 1, 1,   1,   1,    1,   1,   1),
    (2, 1, nan, nan, NULL, nan, nan, 2),
    (3, 1, 3,   3,   nan,  3,   3,   3),
    (4, 2, nan, nan, nan,  nan, nan, 4),
    (5, 2, nan, nan, NULL, nan, nan, 5),
    (6, 3, 5,   5,   5,    5,   5,   6),
    (7, 3, 7,   7,   7,    7,   7,   7);

SELECT '-- by default NaN values are processed';
SELECT k, sum(x), avg(x), count(x), count(), min(x), max(x), uniqExact(x), sum(n), count(n), sum(f), sum(lc), sum(b)
FROM t_skip_nan GROUP BY k ORDER BY k;
SELECT sum(x), avg(x), count(x), count(), uniqExact(x), sum(n), count(n) FROM t_skip_nan;

SET aggregate_functions_skip_nan = 1;

SELECT '-- with keys';
SELECT k, sum(x), avg(x), count(x), count(), min(x), max(x), uniqExact(x), uniq(x), arraySort(groupArray(x)), median(x), varPop(x)
FROM t_skip_nan GROUP BY k ORDER BY k;

SELECT '-- without keys';
SELECT sum(x), avg(x), count(x), count(), min(x), max(x), uniqExact(x), uniq(x), arraySort(groupArray(x)), median(x), varPop(x)
FROM t_skip_nan;

SELECT '-- only NaN values: the same as no values';
SELECT sum(x), avg(x), count(x), count(), min(x), max(x), uniqExact(x), groupArray(x), any(x), sumOrNull(x), sumOrDefault(x), toTypeName(sum(x)) FROM t_skip_nan WHERE k = 2;
SELECT sum(x), avg(x), count(x), count(), min(x), max(x), uniqExact(x), groupArray(x), any(x), sumOrNull(x), sumOrDefault(x), toTypeName(sum(x)) FROM t_skip_nan WHERE 0;

SELECT '-- Float32, LowCardinality, BFloat16';
SELECT k, sum(f), count(f), max(f), sum(lc), count(lc), max(lc), sum(b), count(b), max(b), toTypeName(sum(b)) FROM t_skip_nan GROUP BY k ORDER BY k;
SELECT sum(f), count(f), max(f), sum(lc), count(lc), max(lc), sum(b), count(b), max(b) FROM t_skip_nan;

SELECT '-- Nullable: NaN and NULL are skipped, and the result is NULL if there is nothing else';
SELECT k, sum(n), avg(n), count(n), min(n), max(n), uniqExact(n), arraySort(groupArray(n)), toTypeName(sum(n)) FROM t_skip_nan GROUP BY k ORDER BY k;
SELECT sum(n), avg(n), count(n), min(n), max(n), uniqExact(n), arraySort(groupArray(n)) FROM t_skip_nan;
SELECT sum(n), avg(n), count(n), min(n), max(n), uniqExact(n), groupArray(n) FROM t_skip_nan WHERE k = 2;

SELECT '-- a function of several arguments skips a row if any floating-point argument is NaN';
SELECT k, argMax(id, x), argMin(id, x), argMax(x, id), sum(w), sumIf(w, NOT isNaN(x)), avgWeighted(w, x), avgWeighted(x, w), covarPop(x, n), corr(x, f)
FROM t_skip_nan GROUP BY k ORDER BY k;

SELECT '-- combinators';
SELECT k, sumIf(x, w > 1), countIf(x, w > 1), sumOrNull(x), sumOrDefault(x), avgOrNull(x), maxOrNull(x), sumDistinct(x), sumArgMax(x, w), sumArgMax(w, x),
    sumResample(0, 10, 5)(x, w)
FROM t_skip_nan GROUP BY k ORDER BY k;

SELECT '-- states';
SELECT k, finalizeAggregation(sumState(x)), finalizeAggregation(avgState(x)), finalizeAggregation(countState(x)), finalizeAggregation(uniqExactState(x)),
    toTypeName(sumState(x)), sumSimpleState(x), toTypeName(sumSimpleState(x)), finalizeAggregation(sumStateIf(x, w > 1))
FROM t_skip_nan GROUP BY k ORDER BY k;
-- The states do not depend on the setting, and merging them does not skip anything.
SELECT sumMerge(s), finalizeAggregation(sumMergeState(s)), toTypeName(any(s)) FROM (SELECT sumState(x) AS s FROM t_skip_nan GROUP BY k);
SELECT sumMerge(s) FROM (SELECT sumState(x) AS s FROM t_skip_nan GROUP BY k SETTINGS aggregate_functions_skip_nan = 0);
SELECT sumMerge(s) FROM ((SELECT sumState(x) AS s FROM t_skip_nan WHERE k = 3 SETTINGS aggregate_functions_skip_nan = 0) UNION ALL (SELECT sumState(x) AS s FROM t_skip_nan WHERE k = 1));

SELECT '-- materialized views: the setting of the insert applies, unless the query of the view has its own';
DROP TABLE IF EXISTS t_skip_nan_source;
DROP TABLE IF EXISTS t_skip_nan_states;
DROP TABLE IF EXISTS t_skip_nan_states_with_setting;
DROP VIEW IF EXISTS t_skip_nan_mv;
DROP VIEW IF EXISTS t_skip_nan_mv_with_setting;
CREATE TABLE t_skip_nan_source (k UInt8, x Float64) ENGINE = Memory;
CREATE TABLE t_skip_nan_states (k UInt8, s AggregateFunction(sum, Float64), c AggregateFunction(count, Float64)) ENGINE = Memory;
CREATE TABLE t_skip_nan_states_with_setting AS t_skip_nan_states;
CREATE MATERIALIZED VIEW t_skip_nan_mv TO t_skip_nan_states
    AS SELECT k, sumState(x) AS s, countState(x) AS c FROM t_skip_nan_source GROUP BY k;
CREATE MATERIALIZED VIEW t_skip_nan_mv_with_setting TO t_skip_nan_states_with_setting
    AS SELECT k, sumState(x) AS s, countState(x) AS c FROM t_skip_nan_source GROUP BY k SETTINGS aggregate_functions_skip_nan = 1;
INSERT INTO t_skip_nan_source SETTINGS aggregate_functions_skip_nan = 0 VALUES (1, 1), (1, nan), (1, 3);
INSERT INTO t_skip_nan_source SETTINGS aggregate_functions_skip_nan = 1 VALUES (2, 1), (2, nan), (2, 3);
SELECT k, finalizeAggregation(s), finalizeAggregation(c) FROM t_skip_nan_states ORDER BY k;
SELECT k, finalizeAggregation(s), finalizeAggregation(c) FROM t_skip_nan_states_with_setting ORDER BY k;
DROP VIEW t_skip_nan_mv;
DROP VIEW t_skip_nan_mv_with_setting;
DROP TABLE t_skip_nan_source;
DROP TABLE t_skip_nan_states;
DROP TABLE t_skip_nan_states_with_setting;

SELECT '-- NaN values inside arrays, tuples and maps are not skipped';
SELECT sumArray([x]), sumForEach([x]), sumMap(map(1, x)), count(tuple(x)), countArray([x]) FROM t_skip_nan WHERE k = 1;

SELECT '-- functions that process NULL values process NaN values as well';
SELECT any(x) RESPECT NULLS, first_value(x) RESPECT NULLS, anyLast(x) RESPECT NULLS, last_value(x) RESPECT NULLS FROM (SELECT x FROM t_skip_nan WHERE id = 2);
SELECT any(x), first_value(x), anyLast(x), last_value(x) FROM (SELECT x FROM t_skip_nan WHERE id IN (2, 3) ORDER BY id);
SELECT any(x), first_value(x), anyLast(x), last_value(x) FROM (SELECT x FROM t_skip_nan WHERE id IN (1, 2) ORDER BY id);

SELECT '-- arguments of other types';
SELECT sum(w), sum(toDecimal64(w, 2)), max(toString(x)), count(toString(x)), uniqExact(toString(x)), sum(id) FROM t_skip_nan;

SELECT '-- the setting of a subquery';
SELECT (SELECT sum(x) FROM t_skip_nan SETTINGS aggregate_functions_skip_nan = 0), sum(x) FROM t_skip_nan;
SELECT (SELECT sum(x) FROM t_skip_nan), sum(x) FROM t_skip_nan SETTINGS aggregate_functions_skip_nan = 0;
SELECT a, b FROM (SELECT sum(x) AS a FROM t_skip_nan) AS l, (SELECT sum(x) AS b FROM t_skip_nan SETTINGS aggregate_functions_skip_nan = 0) AS r;

SELECT '-- other ways to calculate aggregate functions are not affected';
SELECT arrayReduce('sum', [1, nan, 3]), arrayReduce('count', [1, nan, 3]), initializeAggregation('sum', nan), arraySum([1, nan, 3]);

SELECT '-- constants';
SELECT sum(nan), count(nan), count(1.5), max(nan), sum(materialize(nan)), count(materialize(nan)), sum(1.5), count(NULL), sum(CAST(nan AS Nullable(Float64)))
FROM numbers(3);

SELECT '-- window functions';
SELECT id, x,
    sum(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum,
    count(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sliding_count,
    max(x) OVER (PARTITION BY k) AS partition_max,
    avg(x) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS sliding_avg,
    count() OVER (PARTITION BY k) AS partition_rows,
    lagInFrame(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS previous,
    sum(n) OVER (PARTITION BY k) AS partition_sum_nullable
FROM t_skip_nan ORDER BY id;

SELECT id, sum(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum
FROM t_skip_nan ORDER BY id SETTINGS aggregate_functions_skip_nan = 0;

-- Without the rows with NaN, the values of `a` and `b` are the same.
SELECT DISTINCT cramersV(a, b) OVER (), round(contingency(a, b) OVER (ORDER BY b ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), 4)
FROM values('a Float64, b UInt8', (1, 1), (1, 1), (2, 2), (2, 2), (nan, 1), (nan, 2));
SELECT cramersV(a, b) FROM values('a Float64, b UInt8', (1, 1), (1, 1), (2, 2), (2, 2), (nan, 1), (nan, 2));
SELECT DISTINCT round(cramersV(a, b) OVER (), 4) FROM values('a Float64, b UInt8', (1, 1), (1, 1), (2, 2), (2, 2), (nan, 1), (nan, 2)) SETTINGS aggregate_functions_skip_nan = 0;

SELECT '-- the plan';
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1, pretty = 0 SELECT sum(x), sum(w), count() FROM t_skip_nan GROUP BY k) WHERE explain LIKE '%Function: %' OR explain LIKE '%Skip NaN%';
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1, pretty = 0 SELECT sum(x), sum(w), count() FROM t_skip_nan GROUP BY k SETTINGS aggregate_functions_skip_nan = 0) WHERE explain LIKE '%Function: %' OR explain LIKE '%Skip NaN%';

DROP TABLE t_skip_nan;
