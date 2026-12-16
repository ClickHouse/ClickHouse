-- An aggregate function called with a single argument that is a state of the same aggregate function merges the states:
-- `sum(state)` is the same as `sumMerge(state)`.

DROP TABLE IF EXISTS rollup_mv;
DROP TABLE IF EXISTS states;
DROP TABLE IF EXISTS states_of_states;
DROP TABLE IF EXISTS rollup;
DROP TABLE IF EXISTS states_or_null;

CREATE TABLE states
(
    k UInt8,
    s AggregateFunction(sum, UInt64),
    c AggregateFunction(count),
    u AggregateFunction(uniq, UInt8),
    q AggregateFunction(quantileExact(0.5), UInt64),
    qs AggregateFunction(quantilesExact(0.5, 0.9), UInt64),
    m AggregateFunction(max, UInt64),
    am AggregateFunction(argMax, String, UInt64),
    x AggregateFunction(any, String),
    uc AggregateFunction(uniqCombined(12), UInt8)
)
ENGINE = MergeTree ORDER BY k;

-- The states are aggregated further by a materialized view: `sumState(state)` is the same as `sumMergeState(state)`.
CREATE TABLE rollup (parity UInt8, s AggregateFunction(sum, UInt64), u AggregateFunction(uniq, UInt8)) ENGINE = AggregatingMergeTree ORDER BY parity;
CREATE MATERIALIZED VIEW rollup_mv TO rollup AS SELECT k % 2 AS parity, sumState(s) AS s, uniqState(u) AS u FROM states GROUP BY parity;

INSERT INTO states
SELECT
    number % 4,
    sumState(number),
    countState(),
    uniqState(number % 7),
    quantileExactState(0.5)(number),
    quantilesExactState(0.5, 0.9)(number),
    maxState(number),
    argMaxState(toString(number), number),
    anyState('hello'),
    uniqCombinedState(12)(number % 7)
FROM numbers(100)
GROUP BY ALL;

INSERT INTO states
SELECT
    number % 4,
    sumState(number),
    countState(),
    uniqState(number % 7),
    quantileExactState(0.5)(number),
    quantilesExactState(0.5, 0.9)(number),
    maxState(number),
    argMaxState(toString(number), number),
    anyState('hello'),
    uniqCombinedState(12)(number % 7)
FROM numbers(100, 100)
GROUP BY ALL;

SELECT 'The same as the -Merge combinator';
SELECT sum(s), count(c), uniq(u), quantileExact(q), quantilesExact(0.5, 0.9)(qs), max(m), argMax(am), any(x), uniqCombined(12)(uc) FROM states;
SELECT sumMerge(s), countMerge(c), uniqMerge(u), quantileExactMerge(q), quantilesExactMerge(0.5, 0.9)(qs), maxMerge(m), argMaxMerge(am), anyMerge(x), uniqCombinedMerge(12)(uc) FROM states;
SELECT toTypeName(sum(s)), toTypeName(count(c)), toTypeName(uniq(u)), toTypeName(quantileExact(q)), toTypeName(quantilesExact(0.5, 0.9)(qs)), toTypeName(argMax(am)), toTypeName(any(x)) FROM states;
SELECT k, sum(s), count(c), uniq(u), max(m), argMax(am) FROM states GROUP BY k ORDER BY k;

SELECT 'The names of the columns are as written in the query';
SELECT sum(s), count(c), quantileExact(0.9)(q), sumIf(s, k = 1) FROM states FORMAT TSVWithNames;

SELECT 'The functions are resolved with the explicit combinator';
SELECT arraySort(groupUniqArray(extract(explain, 'function_name: (\\w+)'))) FROM (EXPLAIN QUERY TREE SELECT sum(s), sumIf(s, k = 1), sumState(s), quantileExact(0.9)(q), SUM(s) FROM states) WHERE explain LIKE '%function_name%';

SELECT 'Other parameters, aliases and names in another case';
SELECT quantileExact(0.9)(q), quantileExactMerge(0.9)(q), medianExact(q), SUM(s), Count(c), MAX(m) FROM states;
-- The functions `quantileExact` and `quantilesExact` have the same states.
SELECT quantilesExact(0.5, 0.9)(q), quantilesExactMerge(0.5, 0.9)(q), quantileExact(0.9)(qs), quantileExactMerge(0.9)(qs) FROM states;
-- The parameters of `uniqCombined` change the state.
SELECT uniqCombined(17)(uc) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT uniqCombined(uc) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'Combinators';
SELECT sumIf(s, k = 1), uniqIf(u, k > 100), sumArray([s, s]), sumForEach([s, s]) FROM states;
SELECT sumOrNull(s), sumOrDefault(s), toTypeName(sumOrNull(s)) FROM states WHERE k > 100;
SELECT toTypeName(sumState(s)), finalizeAggregation(sumState(s)), toTypeName(quantileExactState(0.9)(q)), finalizeAggregation(quantileExactState(0.9)(q)) FROM states;
-- The combinators that transform the arguments pass the states to the nested function.
SELECT uniqMap(map(k, u)), uniqDistinct(u), sumArrayIf([s, s], k = 1), toTypeName(uniqStateMap(map(k, u))) FROM states;
-- Under a combinator with several nested functions, the states are merged if every nested function gets a state of the function.
SELECT sumTuple((s, s)), sumMergeTuple((s, s)), countTuple((c, c)), sumTupleIf((s, s), k = 1), sumIfTuple((s, s), (k = 1, k = 2)), toTypeName(sumStateTuple((s, s))) FROM states;
SELECT sumTuple((s, s)), countTuple((c, c)), toTypeName(sumTuple((s, s))), toTypeName(sumMergeTuple((s, s))), toTypeName(countTuple((c, c))) FROM states WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT sumTuple((s, s)), countTuple((c, c)) FROM remote('127.0.0.{1,2}', currentDatabase(), states);
SELECT sumTuple(t), sumMergeTuple(t) FROM (SELECT CAST((sumState(number), sumState(number)), 'Nullable(Tuple(AggregateFunction(sum, UInt64), AggregateFunction(sum, UInt64)))') AS t FROM numbers(10)) SETTINGS allow_experimental_nullable_tuple_type = 1;
-- The nested functions share the name, so the states are ordinary values if only some of the elements are states of the function.
SELECT countTuple((c, k)), countTuple((c, s)) FROM states;
SELECT sumTuple((s, k)) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The arguments of the combinators are processed as usual: the condition can be `Nullable` or NULL.
SELECT sumIf(s, toNullable(k = 1)), sumMergeIf(s, toNullable(k = 1)), sumIf(s, k = 1 AND NULL), sumMergeIf(s, k = 1 AND NULL), sumIf(s, NULL), sumMergeIf(s, NULL) FROM states;
-- The result is `Nullable` under the same conditions as with the -Merge combinator if the arguments of the combinators are `Nullable`.
SELECT countArgMin(c, n), countMergeArgMin(c, n), toTypeName(countArgMin(c, n)), toTypeName(countMergeArgMin(c, n)),
    uniqArgMax(u, n), uniqMergeArgMax(u, n), toTypeName(uniqArgMax(u, n)), toTypeName(uniqMergeArgMax(u, n)),
    sumArgMin(s, n), sumMergeArgMin(s, n), toTypeName(sumArgMin(s, n)), toTypeName(sumMergeArgMin(s, n)),
    countIf(c, n = 1), countMergeIf(c, n = 1), toTypeName(countIf(c, n = 1)), toTypeName(countMergeIf(c, n = 1))
FROM (SELECT c, u, s, nullIf(k, k) AS n FROM states);
SELECT countTuple(t), countMergeTuple(t), toTypeName(countTuple(t)), toTypeName(countMergeTuple(t))
FROM (SELECT CAST(NULL, 'Nullable(Tuple(AggregateFunction(count), AggregateFunction(count)))') AS t FROM states) SETTINGS allow_experimental_nullable_tuple_type = 1;
-- The exceptions about the combinators are the same as without the states.
SELECT sumIfIf(s, k = 1, k = 1) FROM states; -- { serverError ILLEGAL_AGGREGATION }
SELECT sumIf(s, 'hello') FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT sumResample(s, k) FROM states; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT 'The names of the functions are rewritten as with the -Merge combinator';
-- The function of the state is found by the name written in the query: before -Distinct is removed as redundant.
SELECT uniqDistinct(ud), uniqDistinctMerge(ud) FROM (SELECT uniqDistinctState(number) AS ud FROM numbers(10)) SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1;
SELECT uniqDistinct(ud), uniqDistinctMerge(ud) FROM (SELECT uniqDistinctState(number) AS ud FROM numbers(10)) SETTINGS optimize_redundant_distinct_in_aggregate_functions = 0;
SELECT uniqDistinct(ud) OVER (), uniqDistinctMerge(ud) OVER () FROM (SELECT uniqDistinctState(number) AS ud FROM numbers(10)) SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1;
-- -OrNull is added to `sumMerge`, and it is not added to `countMerge`.
SELECT sum(s), sumMerge(s), count(c), countMerge(c), toTypeName(sum(s)), toTypeName(sumMerge(s)), toTypeName(count(c)), toTypeName(countMerge(c))
FROM states WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT toTypeName(sumState(s)), toTypeName(sumMergeState(s)), toTypeName(countState(c)), toTypeName(countMergeState(c)) FROM states SETTINGS aggregate_functions_null_for_empty = 1;
-- `count(DISTINCT state)` is `uniqExact(state)`: the number of distinct states, if they are not the states of `uniqExact`.
SELECT count(DISTINCT c), count(DISTINCT s), uniqExact(s) FROM states;
SELECT count(DISTINCT ue), uniqExact(ue), uniqExactMerge(ue) FROM (SELECT uniqExactState(number) AS ue FROM numbers(10) GROUP BY number % 2);
-- A function that becomes the function of the state after it is rewritten merges the states as well, also on the shards.
CREATE TABLE states_or_null (x AggregateFunction(anyOrNull, String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO states_or_null SELECT anyOrNullState('hello') FROM numbers(3) GROUP BY number;
SELECT any(x), toTypeName(any(x)) FROM states_or_null SETTINGS aggregate_functions_null_for_empty = 1;
SELECT any(x), toTypeName(any(x)) FROM remote('127.0.0.{1,2}', currentDatabase(), states_or_null) SETTINGS aggregate_functions_null_for_empty = 1;

SELECT 'Window';
SELECT k, sum(s) OVER (ORDER BY k) FROM (SELECT k, sumState(s) AS s FROM states GROUP BY k) ORDER BY k;
SELECT k, arrayMap(x -> finalizeAggregation(x), uniqStateForEach([u, u]) OVER (PARTITION BY k)) FROM (SELECT k, uniqState(u) AS u FROM states GROUP BY k) ORDER BY k;

SELECT 'Materialized view';
SELECT parity, sum(s), uniq(u) FROM rollup GROUP BY parity ORDER BY parity;

SELECT 'Distributed';
SELECT sum(s), count(c), uniq(u), quantileExact(0.9)(q), max(m), argMax(am) FROM remote('127.0.0.{1,2}', currentDatabase(), states);
SELECT k, sum(s), sumIf(s, k = 1), count(c) FROM remote('127.0.0.{1,2}', currentDatabase(), states) GROUP BY k ORDER BY k;
-- An optimization does not make `uniq(state)` out of another expression: the shards would merge the states instead of counting them.
SELECT uniq(tuple(u)), uniq(u), uniq(tuple(n)) FROM (SELECT uniqState(number) AS u, 1 AS n FROM numbers(10)) SETTINGS optimize_injective_functions_inside_uniq = 1;
SELECT uniq(tuple(u)), uniq(u), uniq(tuple(n)) FROM remote('127.0.0.{1,2}', view(SELECT uniqState(number) AS u, 1 AS n FROM numbers(10))) SETTINGS optimize_injective_functions_inside_uniq = 1;

SELECT 'States of other functions are ordinary values';
SELECT count(s), count(u), toTypeName(any(s)), length(groupArray(u)), toTypeName(argMax(q, k)) FROM states;
SELECT sum(u) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT avg(s) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'States as ordinary values of the same function';
-- The type keeps its meaning: the states of `any` over the states of `any`.
CREATE TABLE states_of_states (xx AggregateFunction(any, AggregateFunction(any, String))) ENGINE = Memory;
INSERT INTO states_of_states SELECT anyState(x) FROM states SETTINGS implicit_merge_of_aggregate_function_states = 0;
SELECT toTypeName(any(xx)), finalizeAggregation(any(xx)), toTypeName(anyMerge(xx)), finalizeAggregation(anyMerge(xx)) FROM states_of_states;

SELECT 'The setting is disabled';
SET implicit_merge_of_aggregate_function_states = 0;
SELECT count(c), toTypeName(any(x)), sumMerge(s), merge(s) FROM states;
SELECT sum(s) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT sumIf(s, k = 1) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE rollup_mv;
DROP TABLE states;
DROP TABLE states_of_states;
DROP TABLE rollup;
DROP TABLE states_or_null;
