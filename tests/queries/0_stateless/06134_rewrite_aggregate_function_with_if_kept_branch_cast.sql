-- Related: #139693

SET optimize_rewrite_aggregate_function_with_if = 1;

SELECT length(groupConcat(if(number > 0, toFixedString('a', 2), CAST(NULL AS Nullable(String))))) FROM numbers(3);
SELECT length(groupConcat(if(number > 0, toFixedString('a', 2), CAST(NULL AS LowCardinality(Nullable(String)))))) FROM numbers(3);
SELECT length(groupConcat(if(number = 0, CAST(NULL AS Nullable(String)), materialize(toFixedString('a', 2))))) FROM numbers(3);
SELECT hex(any(if(number > 0, toFixedString('a', 2), CAST(NULL AS Nullable(String))))) FROM numbers(3);
SELECT groupConcat(',')(if(number > 0, toDate('2020-01-01'), CAST(NULL AS Nullable(DateTime('UTC'))))) FROM numbers(3);
SELECT groupConcat(',')(if(number > 0, toDate('2020-01-01'), CAST(NULL AS Nullable(DateTime('UTC'))))) FROM remote('127.0.0.{1,2}', numbers(3));
SELECT count() FROM (EXPLAIN QUERY TREE SELECT groupConcat(',')(if(number > 0, toDate('2020-01-01'), CAST(NULL AS Nullable(DateTime('UTC'))))) FROM numbers(3)) WHERE explain ILIKE '%function_name: groupConcatIf,%';
SELECT length(groupConcat(if(number > 0, toNullable(materialize(toFixedString('a', 2))), CAST(NULL AS Nullable(String))))) FROM numbers(3);
SELECT length(groupConcat(if(number > 0, toLowCardinality(toFixedString('a', 2)), CAST(NULL AS Nullable(String))))) FROM numbers(3);
SELECT length(groupConcat(if(number > 0, toLowCardinality(toNullable(toFixedString('a', 2))), CAST(NULL AS Nullable(String))))) FROM numbers(3);
