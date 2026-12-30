-- https://github.com/ClickHouse/ClickHouse/issues/147722
-- A guard in a lambda protects an expression that uses only captured columns.

SET short_circuit_function_evaluation = 'force_enable';
SELECT 'force_enable', groupArray(arrayMap(a -> if(number > 0, intDiv(100, number), a), [number])) FROM numbers(3);

SET short_circuit_function_evaluation = 'enable';
SELECT 'enable', groupArray(arrayMap(a -> if(number > 0, intDiv(100, number), a), [number])) FROM numbers(3);
SELECT 'and', groupArray(arrayFilter(a -> a > 0 AND intDiv(100, number) = 50, [number])) FROM numbers(3);
SELECT 'or', groupArray(arrayMap(a -> a = 0 OR intDiv(100, number) = 50, [number])) FROM numbers(3);
SELECT 'multiIf', groupArray(arrayMap(a -> multiIf(a = 0, 0, a = 1, 1, intDiv(100, number)), [number])) FROM numbers(3);
SELECT 'case', groupArray(arrayMap(a -> CASE a WHEN 0 THEN 0 ELSE intDiv(100, number) END, [number])) FROM numbers(3);
SELECT 'ifNull', groupArray(arrayMap(a -> ifNull(if(a = 0, 7, NULL), intDiv(100, number)), [number])) FROM numbers(3);
SELECT 'coalesce', groupArray(arrayMap(a -> coalesce(if(a = 0, 7, NULL), intDiv(100, number)), [number])) FROM numbers(3);
SELECT 'Nullable', groupArray(arrayMap(a -> if(a > 0, intDiv(100, toNullable(number)), 0), [number])) FROM numbers(3);
SELECT 'LowCardinality', groupArray(arrayMap(a -> if(a > 0, intDiv(100, toLowCardinality(number)), 0), [number])) FROM numbers(3) SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT 'Decimal', groupArray(arrayMap(a -> if(a > 0, toDecimal64(1, 2) / toDecimal64(number, 2), 0), [number])) FROM numbers(3);
SELECT 'IN', groupArray(arrayMap(a -> if(a > 0, intDiv(100, number) IN (100, 5), 0), [number])) FROM numbers(3);
SELECT 'throwIf', groupArray(arrayMap(a -> if(a > 0, throwIf(number = 0), 0), [number])) FROM numbers(3);
SELECT 'outer lambda', groupArray(arrayMap(a -> if(a > 0, arrayMap(b -> b + intDiv(100, number), range(a)), []), [number])) FROM numbers(3);
SELECT 'inner lambda', groupArray(arrayMap(a -> arrayMap(b -> if(b > 0, intDiv(100, number), 0), [a]), [number])) FROM numbers(3);
SELECT 'a guard in an array lambda inside a map lambda', groupArray(mapExists((k, v) -> arrayExists(b -> b > 0 AND intDiv(100, v) > 60, [v]), map('a', number))) FROM numbers(3);

SELECT 'a map function under an outer guard stays lazy';
SELECT groupArray(if(number > 0, mapExists((k, v) -> v > 0 AND intDiv(100, number) > 60, map('a', 5)), 0)) FROM numbers(3);
SELECT groupArray(if(number > 0, mapApply((k, v) -> (k, if(v > 0, intDiv(100, number), 0)), map('a', 5)), map())) FROM numbers(3);
SELECT groupArray(number > 0 AND mapExists((k, v) -> v > 0 AND intDiv(100, number) > 60, map('a', 5))) FROM numbers(3);
SELECT groupArray(if(number > 0, mapExists((k, v) -> arrayExists(b -> b > 0 AND intDiv(100, number) > 60, [v]), map('a', 5)), 0)) FROM numbers(3);

DROP TABLE IF EXISTS t;
CREATE TABLE t (n UInt64, s String, m Array(UInt64), v ALIAS arrayMap(a -> if(n > 0, intDiv(100, n), a), [n])) ENGINE = MergeTree ORDER BY n;
INSERT INTO t (n, s) VALUES (0, 'x'), (1, 'y'), (2, '20');

SELECT 'ALIAS and WHERE';
SELECT n, v FROM t ORDER BY n;
SELECT n FROM t WHERE arrayExists(a -> a > 0 AND intDiv(100, n) = 50, [n]);

SELECT 'mutation';
ALTER TABLE t UPDATE m = arrayMap(a -> if(n > 0, intDiv(100, n), a), [n]) WHERE 1 SETTINGS mutations_sync = 2;
SELECT n, m FROM t ORDER BY n;

SELECT 'an inner guard over captured columns still protects the parsing of a string';
SELECT arrayMap(a -> if(a > 0, multiIf(n = 0, 0, n = 1, intDiv(100, n), toInt64(s)), 0), [n]) FROM t ORDER BY n;

SELECT 'still calculated once per row';
SELECT countIf(length(arrayDistinct(arrayMap(a -> if(a >= 0, intDiv(4000000000, rand() + 1), 0), range(10)))) != 1) FROM numbers(100);
SELECT arrayMap(a -> if(a > 0, intDiv(100, arrayJoin([1, 2])), 0), [1]) AS r ORDER BY r;
-- `range` produces 5187 elements for all rows, and 100 times more if it is calculated for every `a`.
SELECT sum(length(arrayMap(a -> if(a > 0, range(intDiv(1000, number + 1))[a], 0), range(100)))) FROM numbers(100) SETTINGS function_range_max_elements_in_block = 100000;
-- A string of 10 KB is not copied for every `a`.
SELECT sum(arraySum(arrayMap(a -> if(a > 0, toInt64(s), 0), range(1001)))) FROM (SELECT repeat('0', 9999 + number % 2) || '1' AS s FROM numbers(100)) SETTINGS max_memory_usage = '100M';
SELECT arrayMap(a -> if(a > 0, intDiv(100, n + 1), 0), [1]) AS r FROM t GROUP BY intDiv(100, n + 1) ORDER BY r;

DROP TABLE t;
