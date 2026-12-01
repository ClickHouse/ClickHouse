-- A `multiIf` that can return only one value because of constant conditions becomes this value, for any number of arguments.

SELECT 'first condition is true';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT multiIf(1, toUInt64(7), number = 0, row_number() OVER (ORDER BY number), toUInt64(8)) AS x FROM numbers(3);

SELECT 'false condition, then true condition';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT multiIf(0, row_number() OVER (ORDER BY number), 1, number, number = 2, row_number() OVER (ORDER BY number), toUInt64(9)) AS x FROM numbers(3);

SELECT 'all conditions are false';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT multiIf(0, row_number() OVER (ORDER BY number), 0, toUInt64(8), number) AS x FROM numbers(3);

SELECT 'no window step';
SELECT count() FROM
(
    EXPLAIN SELECT sum(x) FROM
    (
        SELECT multiIf(1, toUInt64(0), number = 0, row_number() OVER (ORDER BY cityHash64(number)), toUInt64(0)) AS x
        FROM numbers(40000000)
    )
)
WHERE explain LIKE '%Window%';

SELECT 'values';
SELECT number,
    multiIf(1, 'a', number = 0, 'b', 'c'),
    multiIf(number = 0, 'a', 1, 'b', number = 2, 'c', 'd'),
    multiIf(0, 'a', number = 0, 'b', 0, 'c', number = 1, 'd', 'e'),
    multiIf(0, 'a', 0, 'b', toString(number)),
    multiIf(NULL, 'a', number = 0, 'b', 'c')
FROM numbers(3) ORDER BY number;

SELECT 'the result type does not change';
SELECT toTypeName(x), x FROM (SELECT multiIf(1, toUInt8(1), number = 0, number, toUInt64(2)) AS x FROM numbers(1));
SELECT toTypeName(x), x FROM (SELECT multiIf(number = 5, toUInt8(1), 1, toUInt8(2), number) AS x FROM numbers(1));

SELECT 'aggregate functions and arrayJoin stay';
SELECT count() FROM (SELECT multiIf(1, toUInt64(5), max(number) > 1, max(number), toUInt64(6)) FROM numbers(10));
SELECT count() FROM (SELECT multiIf(1, toUInt64(5), max(number) > 1, toUInt64(6), toUInt64(7)) FROM numbers(10));
SELECT count() FROM (SELECT multiIf(1, toUInt8(5), number = 0, arrayJoin([1, 2, 3]), 6) FROM numbers(2));

SELECT 'group_by_use_nulls';
SELECT (SELECT c0) FROM (SELECT 1::Bool, 1::UInt8) t0(c0, c1)
GROUP BY multiIf(1, c0, c1, false, true) WITH ROLLUP
ORDER BY multiIf(1, c0, c1, false, true) NULLS LAST
SETTINGS group_by_use_nulls = 1, allow_correlated_subqueries = 1;

SELECT (SELECT c0) FROM (SELECT 1::Bool, 1::UInt8) t0(c0, c1)
GROUP BY multiIf(0, true, 0, false, c0) WITH ROLLUP
ORDER BY multiIf(0, true, 0, false, c0) NULLS LAST
SETTINGS group_by_use_nulls = 1, allow_correlated_subqueries = 1;

SELECT multiIf(number = 0, 'a', 1, 'b', 'c') AS k, count() FROM numbers(3)
GROUP BY k WITH ROLLUP ORDER BY k NULLS LAST SETTINGS group_by_use_nulls = 1;

SELECT 'an unreachable branch gives the common type';
SELECT multiIf(number = 0, 'x', 0, CAST(0, 'Dynamic'), number) AS x, toTypeName(x) FROM numbers(2) ORDER BY number
SETTINGS use_variant_as_common_type = 0;

SELECT 'an unreachable branch gives the time zone';
SELECT multiIf(0, toDateTime(0, 'UTC'), number = 0, toDateTime(0, 'Asia/Tokyo'), toDateTime(0, 'Asia/Tokyo')) AS x, toTypeName(x) FROM numbers(1);

SELECT 'short circuit';
SELECT multiIf(number < 2, if(number = 0, toUInt64(42), intDiv(toUInt64(100), number)), 0, toUInt64(111), if(number > 2, intDiv(toUInt64(100), number), toUInt64(43)))
FROM numbers(4) ORDER BY number SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT 'the reachable branch has a different time zone';
SELECT multiIf(0, toDateTime(0, 'UTC'), 0, toDateTime(1, 'UTC'), toDateTime(number, 'Asia/Tokyo')) AS x, toTypeName(x) FROM numbers(1);
SELECT if(0, toDateTime(0, 'UTC'), toDateTime(number, 'Asia/Tokyo')) AS x, toTypeName(x) FROM numbers(1);

SELECT 'a key stays an expression with ROLLUP and with totals';
SELECT multiIf(1, toUInt64(4), number = 0, toUInt64(3), toUInt64(2)) AS a, count() FROM numbers(2) GROUP BY a WITH ROLLUP ORDER BY a;
SELECT multiIf(1, toUInt64(4), number = 0, toUInt64(3), toUInt64(2)) AS a, count() FROM numbers(2) GROUP BY a WITH ROLLUP ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1;
SELECT multiIf(1, toUInt64(4), number) AS a, count() FROM numbers(2) GROUP BY a WITH ROLLUP ORDER BY a NULLS LAST
SETTINGS group_by_use_nulls = 1, optimize_multiif_to_if = 0;
SELECT multiIf(1, toUInt64(4), number = 0, toUInt64(3), toUInt64(2)) AS a, count() FROM numbers(2) GROUP BY a WITH TOTALS;

SELECT 'a key that contains multiIf stays an expression';
SELECT multiIf(1, 4, number = 0, 3, 2) + 1 AS k, count() FROM numbers(2) GROUP BY k WITH ROLLUP ORDER BY k;
SELECT multiIf(1, 4, number = 0, 3, 2) + 1 AS k, count() FROM numbers(2) GROUP BY k WITH ROLLUP ORDER BY k NULLS LAST
SETTINGS group_by_use_nulls = 1;
SELECT multiIf(1, 4, number = 0, 3, 2) + 1 AS k, count() FROM numbers(2) GROUP BY k WITH ROLLUP HAVING k > 0 ORDER BY k;
SELECT multiIf(1, 4, number = 0, 3, 2) + 1 AS k, count() FROM numbers(2) GROUP BY k WITH TOTALS;

SELECT 'a condition reads a key';
WITH multiIf(1, 1, number = 0, 0, 0) AS k SELECT k, if(k, materialize(7), 8), count() FROM numbers(2) GROUP BY k WITH ROLLUP ORDER BY k DESC;
WITH multiIf(1, 1, number = 0, 0, 0) AS k SELECT k, if(k, materialize(7), 8), count() FROM numbers(2) GROUP BY k WITH ROLLUP ORDER BY k NULLS LAST
SETTINGS group_by_use_nulls = 1;
WITH multiIf(1, 1, number = 0, 0, 0) AS k SELECT k, if(k, materialize(7), 8), count() FROM numbers(2) GROUP BY k WITH TOTALS;

SELECT 'short-circuit evaluation skips a wide unreachable branch';
SELECT sum(length(multiIf(number % 2 = 0, 'a', 0, toFixedString(toString(number), 4096), 'b'))) FROM numbers(65536)
SETTINGS max_block_size = 65536, max_memory_usage = '64Mi', short_circuit_function_evaluation = 'enable';
SELECT sum(length(x)) FROM (SELECT multiIf(number % 2 = 0, 'a', 0, toFixedString(toString(row_number() OVER ()), 4096), 'b') AS x FROM numbers(65536))
SETTINGS max_block_size = 65536, max_memory_usage = '64Mi', short_circuit_function_evaluation = 'enable';
