-- Redundant comparisons of one expression with constants are pruned in OR chains, like in AND chains,
-- and a chain that covers every value is rewritten to `true`.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0;

DROP TABLE IF EXISTS t_or_chain;
CREATE TABLE t_or_chain (id UInt32, x Int32, u UInt8, f Float64, n Nullable(Int32), s String, d Date, lc LowCardinality(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_or_chain SELECT number, number % 20 - 5, number % 256, if(number % 9 = 0, nan, number % 10), if(number % 5 = 0, NULL, number % 10), toString(number % 10), toDate('2024-01-01') + number % 10, toString(number % 3) FROM numbers(1000);

SELECT '-- a comparison that another one covers';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x < 3 OR x < 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x = 5 OR x > 3 OR id = 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE 3 > x OR x < 7 OR s = 'a') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x != 3 OR x > 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE s < 'b' OR s < 'd' OR s = 'c') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE d < '2024-01-03' OR d <= '2024-01-05') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE lc > 'a' OR lc > 'b' OR x = 1) WHERE explain LIKE 'WHERE%';
SELECT '-- a bound that a comparison widens';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x < 3 OR x = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x < 3.5 OR x < 2) WHERE explain LIKE 'WHERE%';
SELECT '-- the chain makes a contradiction visible to the AND chain around it';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x >= 10 AND (x < 3 OR x < 7)) WHERE explain LIKE 'WHERE%';

SELECT '-- a chain that is always true';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x > 5 OR x <= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x != 3 OR s = 'a' OR x = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x != 3 OR x != 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE s >= 'c' OR s < 'd') WHERE explain LIKE 'WHERE%';
SELECT '-- the bounds of an integer type';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE u >= 0 OR s = 'a') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE u > 255 OR s = 'a') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE u > 255 OR u < 0) WHERE explain LIKE 'WHERE%';

SELECT '-- kept: a NaN and a NULL are not ordered, a gap of one value, a chain of equalities, a non-deterministic function';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE f > 5 OR f <= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE f < 3 OR f < 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE n > 5 OR n <= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x > 3 OR x < 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x = 1 OR x = 2 OR x = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE rand() % 9 < 3 OR rand() % 9 < 7) WHERE explain LIKE 'WHERE%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE x < 3 OR x < 7 SETTINGS optimize_redundant_comparisons = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- a comparison that throws is not hidden by a constant, also if it is of a type that is not analyzed';
SELECT count() FROM t_or_chain WHERE x > 5 OR x <= 5 OR x > 'abc'; -- { serverError TYPE_MISMATCH }
SELECT count() FROM t_or_chain WHERE f > 'abc' OR x > 5 OR x <= 5; -- { serverError CANNOT_PARSE_NUMBER }

SELECT '-- the argument of a lambda over an empty array is a Nothing, and so is the chain with it: it is kept';
SELECT arrayMap(x -> or(toUInt8(number) > 255, x), []) FROM numbers(1);
SELECT arrayMap(x -> or(toUInt8(number) > 255, x, toUInt8(number) <= 255), []) FROM numbers(1);
SELECT arrayMap(x -> (toUInt8(number) > 255 OR toUInt8(number) = 0 OR x), [1, 0]) FROM numbers(2);
SELECT '-- a String is compared with a FixedString after padding: these chains are kept';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_or_chain WHERE s < toFixedString('a', 2) OR s >= 'a\0') WHERE explain LIKE 'WHERE%';
SELECT count() FROM values('s String', ('a')) WHERE s < toFixedString('a', 2) OR s >= 'a\0';
SELECT count() FROM values('s String', ('a')) WHERE s < toFixedString('a', 2) OR s = 'a';
SELECT count() FROM values('s LowCardinality(String)', ('a')) WHERE s < toFixedString('a', 2) OR s >= 'a\0';
SELECT count() FROM values('s FixedString(2)', ('a')) WHERE s < 'a' OR s >= 'a\0';
SELECT '-- a FixedString is padded to the length of another FixedString, and it is compared with the name of an Enum';
SELECT '-- without the padding: these chains are kept, and they are false for the row';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM values('s FixedString(2), e Enum8(\'a\' = 1, \'b\' = 2)', ('a', 'a')) WHERE s != toFixedString('a', 2) OR s != toFixedString('a', 3)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM values('s FixedString(2)', ('a')) WHERE s != toFixedString('a', 2) OR s != toFixedString('a', 3);
SELECT count() FROM values('s FixedString(2)', ('a')) WHERE s = CAST('a\0' AS Enum8('a\0' = 1)) OR s != toFixedString('a', 2);
SELECT '-- constants of the type of a FixedString, and names for an Enum, are compared as its values';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM values('s FixedString(2), e Enum8(\'a\' = 1, \'b\' = 2)', ('a', 'a')) WHERE s != toFixedString('a', 2) OR s != toFixedString('b', 2)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM values('s FixedString(2), e Enum8(\'a\' = 1, \'b\' = 2)', ('a', 'a')) WHERE e != 'a' OR e != 'b') WHERE explain LIKE 'WHERE%';

SELECT '-- a Date is compared with a DateTime at its midnight, which two dates share in a time zone that skipped a day:';
SELECT '-- these chains are kept, and they are false for the row';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM values('d Date', ('2011-12-30')) WHERE d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate('2011-12-30')) WHERE explain LIKE 'WHERE%';
SELECT count() FROM values('d Date', ('2011-12-30')) WHERE d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate('2011-12-30');
SELECT count() FROM values('d Date', ('2011-12-30')) WHERE d != toDateTime64('2011-12-31 00:00:00', 3, 'Pacific/Apia') OR d != toDate('2011-12-30');
SELECT count() FROM (SELECT toLowCardinality(toDate('2011-12-30') + number) AS d FROM numbers(1)) WHERE d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate('2011-12-30');
SELECT count() FROM values('d Date', ('2011-12-30')) WHERE d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate('2011-12-30') SETTINGS optimize_redundant_comparisons = 0;
SELECT '-- the same for a Date32, which the comparison converts in another way, and the result is the same without the optimization';
SELECT count() FROM values('d Date32', ('2011-12-30')) WHERE d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate32('2011-12-30');
SELECT count() FROM values('d Date32', ('2011-12-30')) WHERE d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate32('2011-12-30') SETTINGS optimize_redundant_comparisons = 0;

SELECT '-- the values are the same with and without the optimization';
SELECT
    countIf(x < 3 OR x < 7), countIf(x = 5 OR x > 3 OR id = 1), countIf(3 > x OR x < 7 OR s = 'a'), countIf(x != 3 OR x > 5),
    countIf(s < 'b' OR s < 'd' OR s = 'c'), countIf(d < '2024-01-03' OR d <= '2024-01-05'), countIf(lc > 'a' OR lc > 'b' OR x = 1),
    countIf(x < 3 OR x = 3), countIf(x < 3.5 OR x < 2), countIf(x >= 10 AND (x < 3 OR x < 7)),
    countIf(x > 5 OR x <= 5), countIf(x != 3 OR x != 5), countIf(s >= 'c' OR s < 'd'), countIf(u >= 0 OR s = 'a'), countIf(u > 255 OR s = 'a'), countIf(u > 255 OR u < 0),
    countIf(f > 5 OR f <= 5), countIf(f < 3 OR f < 7), countIf(n > 5 OR n <= 5), countIf(x > 3 OR x < 3),
    groupUniqArray(toTypeName(x < 3 OR x < 7)), groupUniqArray(toTypeName(x > 5 OR x <= 5)), groupUniqArray(toTypeName(lc > 'a' OR lc > 'b'))
FROM t_or_chain
SETTINGS optimize_redundant_comparisons = 1;
SELECT
    countIf(x < 3 OR x < 7), countIf(x = 5 OR x > 3 OR id = 1), countIf(3 > x OR x < 7 OR s = 'a'), countIf(x != 3 OR x > 5),
    countIf(s < 'b' OR s < 'd' OR s = 'c'), countIf(d < '2024-01-03' OR d <= '2024-01-05'), countIf(lc > 'a' OR lc > 'b' OR x = 1),
    countIf(x < 3 OR x = 3), countIf(x < 3.5 OR x < 2), countIf(x >= 10 AND (x < 3 OR x < 7)),
    countIf(x > 5 OR x <= 5), countIf(x != 3 OR x != 5), countIf(s >= 'c' OR s < 'd'), countIf(u >= 0 OR s = 'a'), countIf(u > 255 OR s = 'a'), countIf(u > 255 OR u < 0),
    countIf(f > 5 OR f <= 5), countIf(f < 3 OR f < 7), countIf(n > 5 OR n <= 5), countIf(x > 3 OR x < 3),
    groupUniqArray(toTypeName(x < 3 OR x < 7)), groupUniqArray(toTypeName(x > 5 OR x <= 5)), groupUniqArray(toTypeName(lc > 'a' OR lc > 'b'))
FROM t_or_chain
SETTINGS optimize_redundant_comparisons = 0;

DROP TABLE t_or_chain;

SELECT '-- a DateTime constant and a Date constant converted to the same instant are one value in the negated chain';
DROP TABLE IF EXISTS t_or_chain_datetime;
CREATE TABLE t_or_chain_datetime (x DateTime('UTC'), lc LowCardinality(DateTime('UTC'))) ENGINE = Memory SETTINGS allow_suspicious_low_cardinality_types = 1;
INSERT INTO t_or_chain_datetime VALUES ('2024-01-01 00:00:00', '2024-01-01 00:00:00'), ('2024-01-01 00:00:01', '2024-01-01 00:00:01');
SELECT
    countIf(x = toDateTime('2024-01-01 00:00:00', 'UTC') OR x != toDate('2024-01-01')),
    countIf(x != toDate('2024-01-01') OR x = toDateTime('2024-01-01 00:00:00', 'UTC')),
    countIf(x = toDate('2024-01-01') OR x != toDateTime('2024-01-01 00:00:00', 'UTC')),
    countIf(x != toDateTime('2024-01-01 00:00:00', 'UTC') OR x = toDate('2024-01-01')),
    countIf(x = toDateTime('2024-01-01 00:00:00', 'UTC') OR x != toDate32('2024-01-01')),
    countIf(x != toDate32('2024-01-01') OR x = toDateTime('2024-01-01 00:00:00', 'UTC')),
    countIf(lc = toDateTime('2024-01-01 00:00:00', 'UTC') OR lc != toDate('2024-01-01')),
    countIf(lc != toDate32('2024-01-01') OR lc = toDateTime('2024-01-01 00:00:00', 'UTC'))
FROM t_or_chain_datetime
SETTINGS optimize_redundant_comparisons = 1;
SELECT count() FROM t_or_chain_datetime WHERE x = toDateTime('2024-01-01 00:00:00', 'UTC') OR x != toDate('2024-01-01') SETTINGS optimize_redundant_comparisons = 1;
SELECT count() FROM t_or_chain_datetime WHERE lc != toDate32('2024-01-01') OR lc = toDateTime('2024-01-01 00:00:00', 'UTC') SETTINGS optimize_redundant_comparisons = 1;
DROP TABLE t_or_chain_datetime;

SELECT '-- a Date32 bound of a DateTime in another time zone than the session one is compared in the session time zone';
SELECT count() FROM values('x DateTime(\'America/New_York\')', ('2024-01-01 00:00:00'))
WHERE x <= toDate32('2024-01-01') OR x > toDateTime('2024-01-01 00:00:00', 'America/New_York')
SETTINGS session_timezone = 'UTC', optimize_redundant_comparisons = 1;
SELECT count() FROM values('x DateTime(\'America/New_York\')', ('2024-01-01 00:00:00'))
WHERE toDateTime('2024-01-01 00:00:00', 'America/New_York') < x OR toDate32('2024-01-01') >= x
SETTINGS session_timezone = 'UTC', optimize_redundant_comparisons = 1;
SELECT count() FROM (SELECT toLowCardinality(toDateTime('2024-01-01 00:00:00', 'America/New_York')) AS x)
WHERE x <= toDate32('2024-01-01') OR x > toDateTime('2024-01-01 00:00:00', 'America/New_York')
SETTINGS session_timezone = 'UTC', optimize_redundant_comparisons = 1, allow_suspicious_low_cardinality_types = 1;
SELECT count() FROM values('x DateTime(\'America/New_York\')', ('2024-01-01 00:00:00'))
WHERE x <= toDate32('2024-01-01') OR x > toDateTime('2024-01-01 00:00:00', 'America/New_York')
SETTINGS session_timezone = 'UTC', optimize_redundant_comparisons = 0;

SELECT '-- a folded OR keeps the type of the IN argument above it on the shards';
DROP TABLE IF EXISTS t_or_chain_remote;
CREATE TABLE t_or_chain_remote (id String) ENGINE = Memory;
INSERT INTO t_or_chain_remote VALUES ('a'), ('b'), ('c');
SELECT if(id != 'b' OR id != 'a', 'a', 'x') IN ('c', 'b') AS r
FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_chain_remote)
GROUP BY r
SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0, optimize_redundant_comparisons = 1;
SELECT if(id != 'b' AND id = 'b', 'a', 'x') IN ('c', 'b') AS r
FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_chain_remote)
GROUP BY r
SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0, optimize_redundant_comparisons = 1;
SELECT if(id < 'b' AND id > 'c' OR id = 'zz' AND id = 'yy', 'a', 'x') IN ('c', 'b') AS r
FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_chain_remote)
GROUP BY r
SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0, optimize_redundant_comparisons = 1;
DROP TABLE t_or_chain_remote;
