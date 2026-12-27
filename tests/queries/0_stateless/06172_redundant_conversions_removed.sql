-- The conversions that do nothing are removed: `toString` of a string, and `ifNull` with a constant of a value
-- that cannot be NULL. What remains is the value itself, so that the optimizations of a column apply to it,
-- such as the analysis of the primary key. A query that is generated without the knowledge of the types
-- of the columns, like the translation of the LogsQL dialect, has such conversions around every column.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_conversions;
CREATE TABLE t_conversions (s String, ns Nullable(String), ls LowCardinality(String), fs FixedString(3), n UInt64, nn Nullable(UInt64))
ENGINE = MergeTree ORDER BY s;
INSERT INTO t_conversions
SELECT toString(number % 10), if(number % 3 = 0, NULL, toString(number % 5)), toString(number % 4), toString(number % 7), number, if(number % 2 = 0, NULL, number)
FROM numbers(100);

SELECT 'Disabled by default in SQL';
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string, countIf(explain LIKE '%function_name: ifNull,%') AS if_null
FROM (EXPLAIN QUERY TREE SELECT ifNull(toString(s), '') FROM t_conversions);

SET optimize_redundant_conversions = 1;

SELECT 'The values, the names and the types are the same';
SELECT toString(s), ifNull(s, 'x'), ifNull(toString(s), ''), toString(ls), toTypeName(toString(ls)), toString(ns), ifNull(n, 0), ifNull(n = 5, 0)
FROM t_conversions ORDER BY n LIMIT 2 FORMAT TSVWithNamesAndTypes;
SELECT toString(s), ifNull(s, 'x'), ifNull(toString(s), ''), toString(ls), toTypeName(toString(ls)), toString(ns), ifNull(n, 0), ifNull(n = 5, 0)
FROM t_conversions ORDER BY n LIMIT 2 SETTINGS optimize_redundant_conversions = 0 FORMAT TSVWithNamesAndTypes;

SELECT 'The conversions are removed';
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string, countIf(explain LIKE '%function_name: ifNull,%') AS if_null
FROM (EXPLAIN QUERY TREE SELECT toString(s), ifNull(s, 'x'), ifNull(toString(toString(s)), ''), toString(ls), toString(ns), ifNull(n, 0), ifNull(n = 5, 0) FROM t_conversions);

SELECT 'The primary key is used';
SELECT count() FROM t_conversions WHERE ifNull(toString(s), '') = '3' SETTINGS force_primary_key = 1;
SELECT count() FROM t_conversions WHERE ifNull(toString(s) IN ('3', '4'), 0) SETTINGS force_primary_key = 1;

SELECT 'The conversions that do something remain';
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string, countIf(explain LIKE '%function_name: ifNull,%') AS if_null
FROM (EXPLAIN QUERY TREE SELECT toString(n), toString(fs), toString(nn), ifNull(ns, ''), ifNull(nn, 0), ifNull(s, ls), ifNull(n, rand64()) FROM t_conversions);
SELECT toString(n), toString(fs) = '0', toString(nn), ifNull(ns, ''), ifNull(nn, 0), ifNull(s, ls) FROM t_conversions ORDER BY n LIMIT 2;

SELECT 'In the keys of GROUP BY';
SELECT toString(s) AS k, count() FROM t_conversions GROUP BY k ORDER BY k LIMIT 2;
SELECT length(toString(s)) AS l, count() FROM t_conversions GROUP BY toString(s) ORDER BY ALL LIMIT 2;
SELECT toString(toString(s)) AS k, count() FROM t_conversions GROUP BY toString(s) ORDER BY k LIMIT 2;
SELECT ifNull(toString(s), '') AS k, toString(s) AS k2, count() FROM t_conversions GROUP BY ifNull(toString(s), ''), s ORDER BY k LIMIT 2;
SELECT toString(s) AS k, count() FROM t_conversions GROUP BY k ORDER BY k LIMIT 1 BY toString(k) LIMIT 2;

SELECT 'A key that is not a constant has the default value in the row of totals';
SELECT ifNull(toString(s), 'x') AS k, count() FROM t_conversions WHERE n < 10 GROUP BY k WITH TOTALS ORDER BY k LIMIT 1;
SELECT ifNull(materialize('a'), 'x') AS k, count() FROM t_conversions GROUP BY k WITH TOTALS;

SELECT 'A conversion of a constant column of a subquery';
SELECT toString(c) AS k, ifNull(c, 'x') AS k2, count() FROM (SELECT 'a' AS c FROM t_conversions) GROUP BY k, k2 WITH TOTALS;

SELECT 'On several shards';
SELECT toString(s) AS k, ifNull(count(), 0) FROM remote('127.0.0.{1,2}', currentDatabase(), t_conversions) GROUP BY k ORDER BY k LIMIT 2;

SELECT 'The keys of ROLLUP and GROUPING SETS remain different expressions';
SELECT toString(s) AS k, s, count() FROM t_conversions WHERE n < 2 GROUP BY GROUPING SETS ((toString(s)), (s)) ORDER BY ALL;
SELECT toString(s) AS k, count() FROM t_conversions WHERE n < 2 GROUP BY k WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(explain LIKE '%function_name: toString,%') > 0
FROM (EXPLAIN QUERY TREE SELECT toString(s) AS k, count() FROM t_conversions GROUP BY k WITH ROLLUP);

SELECT 'The setting disables it';
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string, countIf(explain LIKE '%function_name: ifNull,%') AS if_null
FROM (EXPLAIN QUERY TREE SELECT ifNull(toString(s), '') FROM t_conversions SETTINGS optimize_redundant_conversions = 0);

SELECT 'Two calls of arrayJoin or of a function that is not deterministic remain two calls';
SELECT count() FROM (SELECT [1, 2]::Array(UInt8) AS a) WHERE arrayJoin(a) > 0 AND arrayJoin(ifNull(a, [])) > 0;
SELECT count() FROM (SELECT arrayJoin(a) AS x FROM (SELECT ['1', '2'] AS a) WHERE arrayJoin(arrayMap(e -> toString(e), a)) != '');
SELECT rand(s) = rand(toString(s)) FROM t_conversions LIMIT 0;
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string
FROM (EXPLAIN QUERY TREE SELECT rand(s), rand(toString(s)) FROM t_conversions);

DROP TABLE t_conversions;

SELECT 'A key that has the conversion is used when the setting is not changed';
SET optimize_redundant_conversions = DEFAULT;
DROP TABLE IF EXISTS t_wrapped_key;
CREATE TABLE t_wrapped_key (p UInt8, s String, k UInt32)
ENGINE = MergeTree ORDER BY (sipHash64(ifNull(p, 0)), sipHash64(toString(s)))
SETTINGS index_granularity = 64;
INSERT INTO t_wrapped_key SELECT toUInt8(intDiv(number, 1024)), toString(intDiv(number, 1024)), toUInt32(number % 1024) FROM numbers(8192);
SELECT sum(k) FROM t_wrapped_key WHERE sipHash64(ifNull(p, 0)) = sipHash64(toUInt8(3)) SETTINGS force_primary_key = 1;
DROP TABLE t_wrapped_key;

SELECT 'An alias shared by arrayJoin and another expression';
SET optimize_redundant_conversions = 1;
SELECT count() FROM (WITH arrayConcat(a, ifNull(a, [])) AS b SELECT arrayJoin(arrayConcat(a, a)) AS x, arrayJoin(b) AS y, b FROM (SELECT [1, 2] AS a));

SELECT 'A GROUP BY key read by a function that is not deterministic';
DROP TABLE IF EXISTS t_grouped_strings;
CREATE TABLE t_grouped_strings (s String) ENGINE = Memory;
INSERT INTO t_grouped_strings VALUES ('a'), ('b');
SELECT count(), rand(length(toString(s))) >= 0 FROM t_grouped_strings GROUP BY length(toString(s));
DROP TABLE t_grouped_strings;

SELECT 'The setting of a subquery';
DROP TABLE IF EXISTS t_scoped_key;
CREATE TABLE t_scoped_key (s String) ENGINE = MergeTree ORDER BY length(toString(s));
INSERT INTO t_scoped_key VALUES ('a');
SELECT count() FROM (SELECT s FROM t_scoped_key WHERE length(toString(s)) = 1 SETTINGS optimize_redundant_conversions = 0, force_primary_key = 1);
SET optimize_redundant_conversions = 0;
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string
FROM (EXPLAIN QUERY TREE SELECT * FROM (SELECT toString(s) FROM t_scoped_key SETTINGS optimize_redundant_conversions = 1));
SELECT countIf(explain LIKE '%function_name: toString,%') AS to_string
FROM (EXPLAIN QUERY TREE SELECT * FROM (SELECT toString(s) FROM t_scoped_key));
DROP TABLE t_scoped_key;
