-- Related: #139693

SET optimize_multiif_to_if = 1, optimize_rewrite_aggregate_function_with_if = 1;

SELECT length(multiIf(number > 0, toFixedString('a', 2), 'b')) FROM numbers(2) ORDER BY number;
SELECT length(tupleElement(multiIf(number > 0, tuple(toFixedString('a', 2)), tuple('b')), 1)) FROM numbers(2) ORDER BY number;
SELECT length(groupConcat(multiIf(number > 0, toFixedString('a', 2), CAST(NULL AS Nullable(String))))) FROM numbers(3);
SELECT length(groupConcat(CASE WHEN number = 0 THEN CAST(NULL AS Nullable(String)) ELSE materialize(toFixedString('a', 2)) END)) FROM numbers(3);
SELECT count() FROM (EXPLAIN QUERY TREE SELECT multiIf(number > 0, toFixedString('a', 2), toFixedString('b', 2)) FROM numbers(2)) WHERE explain ILIKE '%function_name: if,%';
SELECT length(multiIf(number > 0, toNullable(toFixedString('a', 2)), 'b')) FROM numbers(2) ORDER BY number;
SELECT length(multiIf(number > 0, toLowCardinality(toFixedString('a', 2)), 'b')) FROM numbers(2) ORDER BY number;
SELECT length(multiIf(number > 0, toLowCardinality(toNullable(toFixedString('a', 2))), 'b')) FROM numbers(2) ORDER BY number;
