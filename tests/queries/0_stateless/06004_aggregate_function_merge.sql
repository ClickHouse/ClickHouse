-- The aggregate function `merge` merges the states of any aggregate function:
-- it takes the function and its parameters from the type of the argument.

DROP TABLE IF EXISTS states;

CREATE TABLE states
(
    k UInt8,
    s AggregateFunction(sum, UInt64),
    u AggregateFunction(uniq, UInt8),
    q AggregateFunction(quantilesExact(0.5, 0.9), UInt64),
    a AggregateFunction(avg, UInt64),
    am AggregateFunction(argMax, String, UInt64),
    g AggregateFunction(groupArray(3), UInt64),
    c AggregateFunction(count)
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO states
SELECT
    number % 4,
    sumState(number),
    uniqState(number % 7),
    quantilesExactState(0.5, 0.9)(number),
    avgState(number),
    argMaxState(toString(number), number),
    groupArrayState(3)(number),
    countState()
FROM numbers(100)
GROUP BY ALL;

INSERT INTO states
SELECT
    number % 4,
    sumState(number),
    uniqState(number % 7),
    quantilesExactState(0.5, 0.9)(number),
    avgState(number),
    argMaxState(toString(number), number),
    groupArrayState(3)(number),
    countState()
FROM numbers(100, 100)
GROUP BY ALL;

SELECT 'The same as the -Merge combinator';
SELECT merge(s), merge(u), merge(q), merge(a), merge(am), length(merge(g)) FROM states;
SELECT sumMerge(s), uniqMerge(u), quantilesExactMerge(0.5, 0.9)(q), avgMerge(a), argMaxMerge(am), length(groupArrayMerge(3)(g)) FROM states;
SELECT toTypeName(merge(s)), toTypeName(merge(u)), toTypeName(merge(q)), toTypeName(merge(a)), toTypeName(merge(am)), toTypeName(merge(g)) FROM states;
SELECT k, merge(s), merge(u), merge(q), merge(a), merge(am) FROM states GROUP BY k ORDER BY k;

SELECT 'Empty set';
SELECT merge(s), merge(u), merge(q), merge(a), merge(am), merge(g) FROM states WHERE k > 100;
SELECT merge(NULL);

SELECT 'Combinators';
SELECT mergeIf(s, k = 1), mergeIf(u, k > 100) FROM states;
SELECT toTypeName(mergeState(s)), finalizeAggregation(mergeState(s)), toTypeName(mergeState(q)), finalizeAggregation(mergeState(q)) FROM states;
SELECT mergeOrNull(s), mergeOrDefault(s), toTypeName(mergeOrNull(s)) FROM states WHERE k > 100;
SELECT mergeArray([s, s]), mergeForEach([s, s]) FROM states;
-- A redundant -Distinct is removed as for the function with the -Merge combinator: for the states of `uniq`, but not of `sum`.
SELECT mergeDistinct(u), uniqMergeDistinct(u), mergeDistinct(s), sumMergeDistinct(s), mergeDistinctIf(u, k = 1), uniqMergeDistinctIf(u, k = 1) FROM states SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1;
SELECT mergeDistinct(u), uniqMergeDistinct(u), mergeDistinct(s), sumMergeDistinct(s), mergeDistinctIf(u, k = 1), uniqMergeDistinctIf(u, k = 1) FROM states SETTINGS optimize_redundant_distinct_in_aggregate_functions = 0;
SELECT arraySort(groupUniqArray(extract(explain, 'function_name: (\\w+)'))) FROM (EXPLAIN QUERY TREE SELECT mergeDistinct(u), mergeDistinct(s), mergeDistinctIf(u, k = 1) FROM states SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1) WHERE explain LIKE '%function_name%';
-- Every element of the tuple has its own function.
SELECT mergeTuple((s, c, u)), toTypeName(mergeTuple((s, c, u))), mergeTuple((s, c)) = (sumMerge(s), countMerge(c)) FROM states;

SELECT 'Window';
SELECT k, merge(s) OVER (ORDER BY k) FROM (SELECT k, mergeState(s) AS s FROM states GROUP BY k) ORDER BY k;

SELECT 'Functions that take the name of an aggregate function';
SELECT arrayReduce('merge', groupArray(s)) FROM states;
SELECT k, initializeAggregation('merge', s) FROM (SELECT k, mergeState(s) AS s FROM states GROUP BY k) ORDER BY k;

SELECT 'Distributed';
SELECT merge(s), merge(u), merge(q), merge(a), merge(am) FROM remote('127.0.0.{1,2}', currentDatabase(), states);
SELECT k, merge(s), merge(u), mergeIf(s, k = 1) FROM remote('127.0.0.{1,2}', currentDatabase(), states) GROUP BY k ORDER BY k;

SELECT 'The setting aggregate_functions_null_for_empty';
-- The function is processed the same way as the function with the -Merge combinator: the functions like `count` return zero.
SELECT merge(c), countMerge(c), toTypeName(merge(c)), toTypeName(countMerge(c)), merge(s), sumMerge(s), toTypeName(merge(s)), toTypeName(sumMerge(s))
FROM states WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT toTypeName(mergeState(c)), toTypeName(countMergeState(c)), toTypeName(mergeState(s)), toTypeName(sumMergeState(s)), toTypeName(mergeIf(s, k = 1)), toTypeName(sumMergeIf(s, k = 1))
FROM states SETTINGS aggregate_functions_null_for_empty = 1;
SELECT merge(c), merge(s), finalizeAggregation(mergeState(c)), mergeIf(s, k = 1) FROM states SETTINGS aggregate_functions_null_for_empty = 1;
SELECT merge(c), merge(s) FROM remote('127.0.0.{1,2}', currentDatabase(), states) WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
-- Under a combinator with several nested functions: -OrNull is not added if every function returns the default value.
SELECT mergeTuple((c, c)), countMergeTuple((c, c)), toTypeName(mergeTuple((c, c))), toTypeName(countMergeTuple((c, c))),
    mergeTuple((s, s)), sumMergeTuple((s, s)), toTypeName(mergeTuple((s, s))), toTypeName(sumMergeTuple((s, s)))
FROM states WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT toTypeName(mergeStateTuple((c, c))), toTypeName(countMergeStateTuple((c, c))), toTypeName(mergeStateTuple((s, s))), toTypeName(sumMergeStateTuple((s, s)))
FROM states SETTINGS aggregate_functions_null_for_empty = 1;
SELECT mergeTuple((c, s)), toTypeName(mergeTuple((c, s))) FROM states WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT mergeTuple((c, c)), mergeTuple((c, s)) FROM remote('127.0.0.{1,2}', currentDatabase(), states) SETTINGS aggregate_functions_null_for_empty = 1;

SELECT 'Nullable arguments of the combinators';
-- The result is `Nullable` under the same conditions as for the function with the -Merge combinator:
-- it is not for the functions like `count` and `uniq`, which return zero if every value is NULL.
SELECT mergeArgMin(c, n), countMergeArgMin(c, n), toTypeName(mergeArgMin(c, n)), toTypeName(countMergeArgMin(c, n)),
    mergeArgMax(u, n), uniqMergeArgMax(u, n), toTypeName(mergeArgMax(u, n)), toTypeName(uniqMergeArgMax(u, n)),
    mergeArgMin(s, n), sumMergeArgMin(s, n), toTypeName(mergeArgMin(s, n)), toTypeName(sumMergeArgMin(s, n))
FROM (SELECT c, u, s, nullIf(k, k) AS n FROM states);
SELECT mergeArgMin(c, n), countMergeArgMin(c, n), toTypeName(mergeArgMin(c, n)), toTypeName(countMergeArgMin(c, n)),
    mergeArgMax(u, n), uniqMergeArgMax(u, n), toTypeName(mergeArgMax(u, n)), toTypeName(uniqMergeArgMax(u, n)),
    mergeArgMin(s, n), sumMergeArgMin(s, n), toTypeName(mergeArgMin(s, n)), toTypeName(sumMergeArgMin(s, n))
FROM (SELECT c, u, s, toNullable(k) AS n FROM states);
SELECT mergeIf(c, n = 1), countMergeIf(c, n = 1), toTypeName(mergeIf(c, n = 1)), toTypeName(countMergeIf(c, n = 1)),
    mergeIf(c, NULL), countMergeIf(c, NULL), toTypeName(mergeIf(c, NULL)), toTypeName(countMergeIf(c, NULL)),
    mergeIf(s, NULL), sumMergeIf(s, NULL), toTypeName(mergeIf(s, NULL)), toTypeName(sumMergeIf(s, NULL))
FROM (SELECT c, s, nullIf(k, k) AS n FROM states);
SELECT mergeArgMin(c, n), countMergeArgMin(c, n), toTypeName(mergeArgMin(c, n)), toTypeName(countMergeArgMin(c, n))
FROM (SELECT c, nullIf(k, k) AS n FROM states) SETTINGS implicit_merge_of_aggregate_function_states = 0;
SELECT mergeArgMin(c, n), countMergeArgMin(c, n), toTypeName(mergeArgMin(c, n)), toTypeName(countMergeArgMin(c, n)),
    mergeArgMin(s, n), sumMergeArgMin(s, n), toTypeName(mergeArgMin(s, n)), toTypeName(sumMergeArgMin(s, n))
FROM (SELECT c, s, nullIf(k, k) AS n FROM states) WHERE 0 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT arrayReduce('mergeArgMin', [c], [n]), arrayReduce('countMergeArgMin', [c], [n]),
    toTypeName(arrayReduce('mergeArgMin', [c], [n])), toTypeName(arrayReduce('countMergeArgMin', [c], [n]))
FROM (SELECT c, nullIf(k, k) AS n FROM states ORDER BY k LIMIT 1);
SELECT DISTINCT mergeArgMin(c, n) OVER w, countMergeArgMin(c, n) OVER w, toTypeName(mergeArgMin(c, n) OVER w), toTypeName(countMergeArgMin(c, n) OVER w)
FROM (SELECT k, c, nullIf(k, k) AS n FROM states) WINDOW w AS (ORDER BY k);
SELECT mergeArgMin(c, nullIf(k, k)), countMergeArgMin(c, nullIf(k, k)), mergeArgMin(c, toNullable(k)), countMergeArgMin(c, toNullable(k)),
    mergeArgMin(s, nullIf(k, k)), sumMergeArgMin(s, nullIf(k, k)), mergeArgMin(s, toNullable(k)), sumMergeArgMin(s, toNullable(k))
FROM remote('127.0.0.{1,2}', currentDatabase(), states);
-- The functions that process NULL themselves, such as `any_respect_nulls`, do not get the `Null` combinator, and neither does `merge` of their states.
SELECT mergeArgMax(a, n), any_respect_nullsMergeArgMax(a, n), toTypeName(mergeArgMax(a, n)), toTypeName(any_respect_nullsMergeArgMax(a, n))
FROM (SELECT any_respect_nullsState(number % 3) AS a, toNullable(number % 3) AS n FROM numbers(10) GROUP BY number % 3);
-- Under a combinator with several nested functions: the result is not `Nullable` if it is not for every function.
SELECT mergeTupleArgMin((c, c), n), countMergeTupleArgMin((c, c), n), toTypeName(mergeTupleArgMin((c, c), n)), toTypeName(countMergeTupleArgMin((c, c), n)),
    mergeTupleArgMin((s, s), n), sumMergeTupleArgMin((s, s), n), toTypeName(mergeTupleArgMin((s, s), n)), toTypeName(sumMergeTupleArgMin((s, s), n)),
    mergeTupleArgMin((c, s), n), toTypeName(mergeTupleArgMin((c, s), n))
FROM (SELECT c, s, nullIf(k, k) AS n FROM states);
SELECT mergeTuple(t), countMergeTuple(t), toTypeName(mergeTuple(t)), toTypeName(countMergeTuple(t))
FROM (SELECT CAST((c, c), 'Nullable(Tuple(AggregateFunction(count), AggregateFunction(count)))') AS t FROM states) SETTINGS allow_experimental_nullable_tuple_type = 1;
SELECT mergeTuple(t), countMergeTuple(t), toTypeName(mergeTuple(t)), toTypeName(countMergeTuple(t))
FROM (SELECT CAST(NULL, 'Nullable(Tuple(AggregateFunction(count), AggregateFunction(count)))') AS t FROM states) SETTINGS allow_experimental_nullable_tuple_type = 1;
SELECT mergeTuple(t), sumMergeTuple(t), toTypeName(mergeTuple(t)), toTypeName(sumMergeTuple(t))
FROM (SELECT CAST(NULL, 'Nullable(Tuple(AggregateFunction(sum, UInt64), AggregateFunction(sum, UInt64)))') AS t FROM states) SETTINGS allow_experimental_nullable_tuple_type = 1;
SELECT mergeTuple(t), toTypeName(mergeTuple(t))
FROM (SELECT CAST(NULL, 'Nullable(Tuple(AggregateFunction(count), AggregateFunction(sum, UInt64)))') AS t FROM states) SETTINGS allow_experimental_nullable_tuple_type = 1;

SELECT 'A type with the function merge';
-- The function `merge` has the state of the function that it merges, but it can be written in the name of a type as well.
-- Its states are merged by the function `merge` the same way as by the function with the -Merge combinator, which is `mergeMerge`.
DROP TABLE IF EXISTS states_of_merge;
CREATE TABLE states_of_merge
(
    k UInt8,
    c AggregateFunction(merge, AggregateFunction(count)),
    s AggregateFunction(merge, AggregateFunction(sum, UInt64)),
    u AggregateFunction(merge, AggregateFunction(uniq, UInt8))
)
ENGINE = MergeTree ORDER BY k;
INSERT INTO states_of_merge SELECT k, c, s, u FROM states;
SELECT toTypeName(mergeState(c)), toTypeName(countMergeState(c)) FROM states;
SELECT merge(c), mergeMerge(c), merge(s), mergeMerge(s), merge(u), mergeMerge(u) FROM states_of_merge;
SELECT mergeArgMin(c, n), mergeMergeArgMin(c, n), toTypeName(mergeArgMin(c, n)), toTypeName(mergeMergeArgMin(c, n)),
    mergeArgMin(s, n), mergeMergeArgMin(s, n), toTypeName(mergeArgMin(s, n)), toTypeName(mergeMergeArgMin(s, n))
FROM (SELECT c, s, nullIf(k, k) AS n FROM states_of_merge);
SELECT merge(c), mergeMerge(c), toTypeName(merge(c)), toTypeName(mergeMerge(c)), merge(s), mergeMerge(s), toTypeName(merge(s)), toTypeName(mergeMerge(s))
FROM states_of_merge WHERE k > 100 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT mergeDistinct(u), mergeMergeDistinct(u), mergeDistinct(s), mergeMergeDistinct(s) FROM states_of_merge;
SELECT arraySort(groupUniqArray(extract(explain, 'function_name: (\\w+)'))) FROM (EXPLAIN QUERY TREE SELECT mergeDistinct(u), mergeMergeDistinct(u), mergeDistinct(s), mergeMergeDistinct(s) FROM states_of_merge SETTINGS optimize_redundant_distinct_in_aggregate_functions = 1) WHERE explain LIKE '%function_name%';
SELECT merge(c), mergeMerge(c), mergeArgMin(c, nullIf(k, k)), mergeMergeArgMin(c, nullIf(k, k)) FROM remote('127.0.0.{1,2}', currentDatabase(), states_of_merge);
DROP TABLE states_of_merge;

SELECT 'Errors';
SELECT merge(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT merge(k) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT merge() FROM states; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT merge(s, u) FROM states; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT merge(0.5)(q) FROM states; -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }

DROP TABLE states;
