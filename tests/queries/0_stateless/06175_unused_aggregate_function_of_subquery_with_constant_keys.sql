-- With `empty_result_for_aggregation_by_constant_keys_on_empty_set = 0` a query with constant GROUP BY keys returns
-- one row for an empty input, but only while it has aggregate functions. The aggregate function of a subquery
-- was removed as an unused column, and the subquery returned no rows.

SET empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;

SELECT 'The subquery itself';
SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k;

SELECT 'Only the key is read';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k);
SELECT count() FROM (SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k));

SELECT 'No column is read';
SELECT count() FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k);

SELECT 'The aggregate function is not used anymore only after the other optimizations';
SELECT count() FROM (SELECT if(1, k, c) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k));

SELECT 'GROUPING SETS';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k)));

SELECT 'One of the queries of a UNION ALL';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k UNION ALL SELECT 2, 3) ORDER BY k;

SELECT 'On several shards';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM remote('127.0.0.{1,2}', system.one) WHERE 0 GROUP BY k);

SELECT 'A key that is not a constant';
SELECT k FROM (SELECT number AS k, count() AS c FROM numbers(0) GROUP BY k);
SELECT k FROM (SELECT number AS k, count() AS c FROM numbers(2) GROUP BY k) ORDER BY k;

SELECT 'An input that is not empty';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(3) GROUP BY k);

SELECT 'The default value of the setting';
SET empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k);
SELECT count() FROM (SELECT if(1, k, c) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k));
