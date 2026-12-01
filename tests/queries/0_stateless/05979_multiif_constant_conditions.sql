-- A `multiIf` with constant conditions keeps only the branches that it can take, for any number of arguments.

SELECT 'first condition is true';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT multiIf(1, toUInt64(7), number = 0, row_number() OVER (ORDER BY number), toUInt64(8)) AS x FROM numbers(3);

SELECT 'middle condition is true';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT multiIf(number = 0, toUInt64(7), 1, toUInt64(8), number = 2, row_number() OVER (ORDER BY number), toUInt64(9)) AS x FROM numbers(3);

SELECT 'false conditions';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT multiIf(0, row_number() OVER (ORDER BY number), number = 0, toUInt64(7), 0, toUInt64(8), toUInt64(9)) AS x FROM numbers(3);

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
