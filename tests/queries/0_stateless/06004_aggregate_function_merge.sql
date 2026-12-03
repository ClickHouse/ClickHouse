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

SELECT 'Errors';
SELECT merge(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT merge(k) FROM states; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT merge() FROM states; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT merge(s, u) FROM states; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT merge(0.5)(q) FROM states; -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }

DROP TABLE states;
