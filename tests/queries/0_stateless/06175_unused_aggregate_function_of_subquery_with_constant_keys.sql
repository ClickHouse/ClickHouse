-- The constant GROUP BY keys are removed only while the query has aggregate functions, and the result depends on it:
-- with `empty_result_for_aggregation_by_constant_keys_on_empty_set = 0` the query returns one row for an empty input,
-- and with GROUPING SETS a set that has only constant keys is a set without keys, for every value of the setting.
-- The aggregate functions of a subquery were removed as unused columns, and the subquery returned other rows.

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

-- The second aggregate function throws when it is calculated, so the query works only if this function is removed.
SELECT 'Only one aggregate function is kept';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c, sum(throwIf(number >= 0)) AS s FROM numbers(3) GROUP BY k);

SELECT 'The default value of the setting';
SET empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k);
SELECT count() FROM (SELECT if(1, k, c) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY k));

SELECT 'GROUPING SETS with a constant key and an empty set';
SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ());
SELECT count() FROM (SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ())));
SELECT count() FROM (SELECT if(1, k, c) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), ())));

SELECT 'GROUPING SETS with a constant key and another key';
SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), (number % 2));
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), (number % 2)));
SELECT if(1, k, c) FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(0) GROUP BY GROUPING SETS ((k), (number % 2)));

SELECT 'GROUPING SETS, an input that is not empty';
SELECT k FROM (SELECT toUInt64(1) AS k, count() AS c FROM numbers(3) GROUP BY GROUPING SETS ((k), ())) ORDER BY k;

SELECT 'GROUPING SETS, only one aggregate function is kept';
SELECT k FROM (SELECT number % 2 AS k, count() AS c, sum(throwIf(number >= 0)) AS s FROM numbers(3) GROUP BY GROUPING SETS ((k), ())) ORDER BY k;

SELECT 'GROUP BY without GROUPING SETS still loses all the unused aggregate functions';
SELECT k FROM (SELECT number % 2 AS k, sum(throwIf(number >= 0)) AS s FROM numbers(3) GROUP BY k) ORDER BY k;
