-- With `empty_result_for_aggregation_by_constant_keys_on_empty_set = 0` a query with constant GROUP BY keys returns
-- one row for an empty input, but `optimize_aggregators_of_group_by_keys` removed its last aggregate function,
-- and the query without aggregate functions returned no rows.

SET empty_result_for_aggregation_by_constant_keys_on_empty_set = 0, optimize_aggregators_of_group_by_keys = 1;

SELECT count() FROM (SELECT max('a') AS m FROM numbers(0) GROUP BY 'a');
SELECT max('a') FROM numbers(0) GROUP BY 'a';
SELECT max('a'), count() FROM numbers(0) GROUP BY 'a';
SELECT any('x'), anyLast('y') FROM numbers(0) GROUP BY 'x', 'y';
SELECT groupBitOr(toUInt8(5)), quantileExact(toUInt8(5)) FROM numbers(0) GROUP BY toUInt8(5);
SELECT min(toLowCardinality('a')) FROM numbers(0) GROUP BY toLowCardinality('a');
SELECT max(multiIf(1, 'k', toString(number))) FROM numbers(0) GROUP BY multiIf(1, 'k', toString(number));
SELECT max('a') FROM numbers(0) GROUP BY GROUPING SETS (('a'));
SELECT max('a') FROM remote('127.0.0.{1,2}', system.one) WHERE 0 GROUP BY 'a';

SELECT '-- non-empty input';
SELECT max('a'), count() FROM numbers(3) GROUP BY 'a';
SELECT number % 2 AS k, any(k) FROM numbers(4) GROUP BY k ORDER BY k;

SELECT '-- default setting';
SELECT count() FROM (SELECT max('a') AS m FROM numbers(0) GROUP BY 'a') SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;
SELECT max('a') FROM numbers(0) GROUP BY 'a' SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;
