-- `mergeState` is the aggregate function `merge` with the `-State` combinator: it merges the states and returns
-- the merged state. Its type is the type of the argument, as with `fMergeState` for the states of the function `f`.

DROP TABLE IF EXISTS states;
DROP TABLE IF EXISTS rollup;
DROP TABLE IF EXISTS rollup_mv;
DROP TABLE IF EXISTS states_with_projection;

CREATE TABLE states
(
    k UInt8,
    g UInt8,
    c AggregateFunction(count),
    s AggregateFunction(sum, UInt64),
    u AggregateFunction(uniq, UInt64),
    q AggregateFunction(quantilesExact(0.5, 0.9), UInt64),
    a AggregateFunction(argMax, String, UInt64),
    i AggregateFunction(sumIf, UInt64, UInt8)
)
ENGINE = AggregatingMergeTree ORDER BY (g, k);

CREATE TABLE rollup (g UInt8, c AggregateFunction(count), s AggregateFunction(sum, UInt64), q AggregateFunction(quantilesExact(0.5, 0.9), UInt64))
ENGINE = AggregatingMergeTree ORDER BY g;

CREATE MATERIALIZED VIEW rollup_mv TO rollup AS SELECT g, mergeState(c) AS c, mergeState(s) AS s, mergeState(q) AS q FROM states GROUP BY g;

-- The keys of the two inserts do not intersect, so the table has 60 rows regardless of the merges.
INSERT INTO states
SELECT number % 10 AS k, number % 3 AS g, countState(), sumState(number), uniqState(number), quantilesExactState(0.5, 0.9)(number),
    argMaxState(toString(number), number), sumIfState(number, number % 2 = 0)
FROM numbers(1000) GROUP BY k, g;

INSERT INTO states
SELECT 10 + number % 10 AS k, number % 3 AS g, countState(), sumState(number), uniqState(number), quantilesExactState(0.5, 0.9)(number),
    argMaxState(toString(number), number), sumIfState(number, number % 2 = 0)
FROM numbers(1000, 1000) GROUP BY k, g;

SELECT 'The type of the result is the type of the argument';
SELECT arrayJoin([toTypeName(mergeState(c)), toTypeName(mergeState(s)), toTypeName(mergeState(u)), toTypeName(mergeState(q)),
    toTypeName(mergeState(a)), toTypeName(mergeState(i))])
FROM states;

SELECT 'The state is the same as with -MergeState';
SELECT
    toTypeName(mergeState(c)) = toTypeName(countMergeState(c)) AND hex(mergeState(c)) = hex(countMergeState(c)),
    toTypeName(mergeState(s)) = toTypeName(sumMergeState(s)) AND hex(mergeState(s)) = hex(sumMergeState(s)),
    toTypeName(mergeState(u)) = toTypeName(uniqMergeState(u)) AND hex(mergeState(u)) = hex(uniqMergeState(u)),
    toTypeName(mergeState(q)) = toTypeName(quantilesExactMergeState(0.5, 0.9)(q)) AND finalizeAggregation(mergeState(q)) = quantilesExactMerge(0.5, 0.9)(q),
    toTypeName(mergeState(a)) = toTypeName(argMaxMergeState(a)) AND hex(mergeState(a)) = hex(argMaxMergeState(a)),
    toTypeName(mergeState(i)) = toTypeName(sumIfMergeState(i)) AND hex(mergeState(i)) = hex(sumIfMergeState(i))
FROM states;
SELECT g, finalizeAggregation(mergeState(c)), finalizeAggregation(mergeState(s)), finalizeAggregation(mergeState(u)),
    finalizeAggregation(mergeState(q)), finalizeAggregation(mergeState(a)), finalizeAggregation(mergeState(i))
FROM states GROUP BY g ORDER BY g;
SELECT g, countMerge(c), sumMerge(s), uniqMerge(u), quantilesExactMerge(0.5, 0.9)(q), argMaxMerge(a), sumIfMerge(i) FROM states GROUP BY g ORDER BY g;
-- The merged states are states again.
SELECT merge(m), toTypeName(mergeState(m)), finalizeAggregation(mergeState(m)) FROM (SELECT g, mergeState(s) AS m FROM states GROUP BY g);
-- With the implicit merge of states, the function of the states can be written instead of `merge`.
SELECT hex(sumState(s)) = hex(mergeState(s)), toTypeName(sumState(s)) FROM states SETTINGS implicit_merge_of_aggregate_function_states = 1;

SELECT 'Empty input';
SELECT toTypeName(mergeState(s)), finalizeAggregation(mergeState(s)), finalizeAggregation(mergeState(a)), finalizeAggregation(mergeState(q))
FROM states WHERE k > 100;
SELECT g, finalizeAggregation(mergeState(s)) FROM states WHERE k > 100 GROUP BY g;
SELECT toTypeName(mergeState(s)), toTypeName(mergeState(c)), finalizeAggregation(mergeState(s)), finalizeAggregation(sumMergeState(s)),
    finalizeAggregation(mergeState(c)), finalizeAggregation(countMergeState(c))
FROM states WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT toTypeName(mergeState(s)), finalizeAggregation(mergeState(s)), finalizeAggregation(sumMergeState(s))
FROM states SETTINGS aggregate_functions_null_for_empty = 1;

SELECT 'Combinators after and before -State';
SELECT toTypeName(mergeStateIf(s, k < 5)), finalizeAggregation(mergeStateIf(s, k < 5)), sumMergeIf(s, k < 5) FROM states;
SELECT toTypeName(mergeIfState(s, k < 5)), finalizeAggregation(mergeIfState(s, k < 5)), finalizeAggregation(sumMergeIfState(s, k < 5)) FROM states;
SELECT toTypeName(mergeStateArray([s, s])), finalizeAggregation(mergeStateArray([s, s])), sumMergeArray([s, s]) FROM states;
SELECT toTypeName(mergeStateForEach([s, s])), arrayMap(x -> finalizeAggregation(x), mergeStateForEach([s, s])), sumMergeForEach([s, s]) FROM states;
SELECT toTypeName(mergeStateOrNull(s)), finalizeAggregation(mergeStateOrNull(s)), finalizeAggregation(sumMergeStateOrNull(s)) FROM states WHERE k > 100;
SELECT toTypeName(mergeOrNullState(s)), finalizeAggregation(mergeOrNullState(s)), finalizeAggregation(sumMergeOrNullState(s)) FROM states WHERE k > 100;
SELECT toTypeName(mergeState(DISTINCT s)), finalizeAggregation(mergeState(DISTINCT s)), finalizeAggregation(mergeStateDistinct(s)), sumMergeDistinct(s) FROM states;
SELECT toTypeName(mergeStateArgMin(s, k)), finalizeAggregation(mergeStateArgMin(s, k)), sumMergeArgMin(s, k) FROM states;
SELECT toTypeName(mergeStateMap(map(g, s))), mapApply((x, y) -> (x, finalizeAggregation(y)), mergeStateMap(map(g, s))), sumMergeMap(map(g, s)) FROM states;
SELECT toTypeName(mergeStateTuple((s, c))), finalizeAggregation(mergeTupleState((s, c))), mergeTuple((s, c)) FROM states;

SELECT 'A rollup through a materialized view';
SELECT g, merge(c), merge(s), merge(q) FROM rollup GROUP BY g ORDER BY g;
SELECT g, countMerge(c), sumMerge(s), quantilesExactMerge(0.5, 0.9)(q) FROM states GROUP BY g ORDER BY g;

SELECT 'An aggregate projection';
CREATE TABLE states_with_projection
(
    k UInt8,
    g UInt8,
    s AggregateFunction(sum, UInt64),
    q AggregateFunction(quantilesExact(0.5, 0.9), UInt64),
    PROJECTION p (SELECT g, mergeState(s), mergeState(q) GROUP BY g)
)
ENGINE = MergeTree ORDER BY (g, k);

INSERT INTO states_with_projection SELECT k, g, s, q FROM states WHERE k < 10;
INSERT INTO states_with_projection SELECT k, g, s, q FROM states WHERE k >= 10;

SELECT g, finalizeAggregation(mergeState(s)), finalizeAggregation(mergeState(q)) FROM states_with_projection GROUP BY g ORDER BY g
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_parallel_replicas = 0;
SELECT g, finalizeAggregation(mergeState(s)), finalizeAggregation(mergeState(q)) FROM states_with_projection GROUP BY g ORDER BY g
SETTINGS optimize_use_projections = 0;
OPTIMIZE TABLE states_with_projection FINAL;
SELECT g, finalizeAggregation(mergeState(s)), finalizeAggregation(mergeState(q)) FROM states_with_projection GROUP BY g ORDER BY g
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_parallel_replicas = 0;

SELECT 'Distributed queries';
SELECT g, toTypeName(mergeState(s)), finalizeAggregation(mergeState(s)), sumMerge(s), finalizeAggregation(mergeState(q)), quantilesExactMerge(0.5, 0.9)(q)
FROM remote('127.0.0.{1,2}', currentDatabase(), states) GROUP BY g ORDER BY g;
SELECT finalizeAggregation(mergeState(s)), sumMerge(s), finalizeAggregation(mergeStateIf(s, k < 5)), sumMergeIf(s, k < 5), hex(mergeState(u)) = hex(uniqMergeState(u))
FROM remote('127.0.0.{1,2}', currentDatabase(), states) SETTINGS prefer_localhost_replica = 0;
SELECT toTypeName(mergeState(s)), finalizeAggregation(mergeState(s)), finalizeAggregation(sumMergeState(s))
FROM remote('127.0.0.{1,2}', currentDatabase(), states) WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;

SELECT 'Window functions';
SELECT k, toTypeName(m), finalizeAggregation(m), e
FROM (SELECT k, mergeState(s) OVER w AS m, sumMerge(s) OVER w AS e FROM states WHERE g = 0 WINDOW w AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))
ORDER BY k LIMIT 3;
SELECT count(), countIf(finalizeAggregation(m) = e)
FROM (SELECT mergeState(s) OVER w AS m, sumMerge(s) OVER w AS e FROM states WINDOW w AS (PARTITION BY g ORDER BY k));

SELECT 'Errors';
SELECT mergeState(k) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT mergeState(s, c) FROM states; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT mergeState(1)(s) FROM states; -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }
SELECT mergeState(g) FROM rollup; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE rollup_mv;
DROP TABLE rollup;
DROP TABLE states_with_projection;
DROP TABLE states;
