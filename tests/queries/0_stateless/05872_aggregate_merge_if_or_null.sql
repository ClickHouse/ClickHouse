-- -MergeIf and -MergeStateIf must merge -OrNull states, the same as -Merge does.
SET enable_analyzer = 1;

SET aggregate_functions_null_for_empty = 1;

-- States produced under the same setting are sumOrNull states.
SELECT sumMerge(s) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumMergeIf(s, k = 1), sumMergeIf(s, k = 5) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumMergeIfOrNull(s, k = 1), sumMergeIfOrNull(s, k = 5) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT finalizeAggregation(sumMergeStateIf(s, k = 1)), finalizeAggregation(sumMergeStateIf(s, k = 5)) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumMergeIf(s, k = 1) OVER () FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumOrNullMergeIf(s, k = 1), sumOrNullMergeIf(s, k = 5) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);

-- Shards resolve the rewritten names again: the rewrite must be idempotent.
SELECT sumMergeIf(s, k = 1), sumMergeIf(s, k = 5) FROM remote('127.0.0.{1,2}', view(SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k)) SETTINGS prefer_localhost_replica = 0;
SELECT finalizeAggregation(sumMergeStateIf(s, k = 1)), finalizeAggregation(sumMergeStateIf(s, k = 5)) FROM remote('127.0.0.{1,2}', view(SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k)) SETTINGS prefer_localhost_replica = 0;

DROP TABLE IF EXISTS aggregate_merge_if_or_null;
CREATE TABLE aggregate_merge_if_or_null (k UInt64, s AggregateFunction(sum, UInt64), n AggregateFunction(sumOrNull, UInt64)) ENGINE = Memory;
INSERT INTO aggregate_merge_if_or_null SELECT number % 3, sumState(number), sumOrNullState(number) FROM numbers(9) GROUP BY number % 3 SETTINGS aggregate_functions_null_for_empty = 0;

-- Plain sum states keep working.
SELECT sumMergeIf(s, k = 1), sumMergeIf(s, k = 5) FROM aggregate_merge_if_or_null;
SELECT sumMergeIf(n, k = 1), sumMergeIf(n, k = 5) FROM aggregate_merge_if_or_null;

SET aggregate_functions_null_for_empty = 0;

SELECT sumMergeIfOrNull(s, k = 1), sumMergeIfOrNull(s, k = 5) FROM aggregate_merge_if_or_null;
SELECT sumMergeIfOrNull(n, k = 1), sumMergeIfOrNull(n, k = 5) FROM aggregate_merge_if_or_null;
SELECT finalizeAggregation(sumMergeStateIfOrNull(n, k = 1)), finalizeAggregation(sumMergeStateIfOrNull(n, k = 5)) FROM aggregate_merge_if_or_null;

DROP TABLE aggregate_merge_if_or_null;

-- Combinators after -If and container combinators also merge -OrNull states.
SET aggregate_functions_null_for_empty = 1;
SELECT finalizeAggregation(sumMergeIfState(s, k = 1)), finalizeAggregation(sumMergeIfState(s, k = 5)) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumMergeIfArray([s], [k = 1]), sumMergeIfArray([s], [k = 5]) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumMergeArray([s]) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT finalizeAggregation(sumMergeIfState(s, k = 1)), sumMergeIfArray([s], [k = 1]) FROM remote('127.0.0.{1,2}', view(SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k)) SETTINGS prefer_localhost_replica = 0;

-- The rewritten names are kept when resolved again, also by servers without this rewrite.
SELECT trim(explain) FROM (EXPLAIN QUERY TREE SELECT sumMergeIf(s, k = 1), sumMergeStateIf(s, k = 1), sumMergeIfState(s, k = 1), sumMergeIfArray([s], [k = 1]) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k)) WHERE explain LIKE '%function_type: aggregate%';
SELECT sumOrNullMergeOrNullIf(s, k = 1), toTypeName(sumOrNullMergeIfOrNullState(s, k = 1)), sumOrNullMergeIfArrayOrNull([s], [k = 1]) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);

-- Functions returning a default value for empty input, such as `uniq`.
SET aggregate_functions_null_for_empty = 0;
SELECT uniqMergeIfOrNull(u, k = 1), uniqMergeIfOrNull(u, k = 5) FROM (SELECT number % 3 AS k, uniqOrNullState(number) AS u FROM numbers(9) GROUP BY k);
SET aggregate_functions_null_for_empty = 1;
SELECT uniqMergeIf(u, k = 1), uniqMergeIf(u, k = 5) FROM (SELECT number % 3 AS k, uniqOrNullState(number) AS u FROM numbers(9) GROUP BY k);

-- Wrappers after -MergeIf: -OrDefault, -ArgMax.
SET aggregate_functions_null_for_empty = 1;
SELECT sumMergeIfOrDefault(s, k = 1) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);
SELECT sumMergeIfArgMax(s, toUInt8(1), k) FROM (SELECT number % 3 AS k, sumState(number) AS s FROM numbers(9) GROUP BY k);

-- Explicit -OrNull not at the end, without the setting.
SET aggregate_functions_null_for_empty = 0;
SELECT sumMergeOrNullIf(n, k = 1), finalizeAggregation(sumMergeIfOrNullState(n, k = 1)) FROM (SELECT number % 3 AS k, sumOrNullState(number) AS n FROM numbers(9) GROUP BY k);

-- Legacy `sumOrNullOrNull` states with an explicit `sumOrNull` prefix.
DROP TABLE IF EXISTS aggregate_merge_if_or_null_legacy;
CREATE TABLE aggregate_merge_if_or_null_legacy (k UInt64, n AggregateFunction(sumOrNullOrNull, UInt64)) ENGINE = Memory;
INSERT INTO aggregate_merge_if_or_null_legacy SELECT number % 3, sumOrNullOrNullState(number) FROM numbers(9) GROUP BY number % 3;
SET aggregate_functions_null_for_empty = 1;
SELECT sumOrNullMergeIf(n, k = 1), finalizeAggregation(sumOrNullMergeStateIf(n, k = 1)) FROM aggregate_merge_if_or_null_legacy;
DROP TABLE aggregate_merge_if_or_null_legacy;
