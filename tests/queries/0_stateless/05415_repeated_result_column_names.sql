-- A query can return several columns with one name. Reading a column by such a name is an error.
-- https://github.com/ClickHouse/ClickHouse/issues/126525

SELECT '-- Explicit aliases';
SELECT 1 AS x, 2 AS x FORMAT TSVWithNames;
SELECT number AS x, toString(number + 1) AS x FROM numbers(2) ORDER BY number FORMAT TSVWithNamesAndTypes;
SELECT 1 AS x, 'a' AS x FORMAT JSONEachRow;
SELECT x + 1 AS x, x + 2 AS x FROM (SELECT 1 AS x) SETTINGS prefer_column_name_to_alias = 1 FORMAT TSVWithNames;
WITH 2 AS x SELECT 1 AS x, 1 AS x;
SELECT CURRENT_DATABASE AS x, CURRENT_DATABASE AS x, 1 AS x FROM numbers(0) FORMAT TSVWithNames;
SELECT untuple((1, 2)) AS x, untuple((3, 4)) AS x FORMAT TSVWithNames;
SELECT 'names of nested aliases are still made unique';
SELECT 1 AS x, 2 AS x, tuple(1 AS y), tuple(2 AS y) FORMAT TSVWithNames;
SELECT 1 AS x, tuple(2 AS x), tuple(3 AS x) FORMAT TSVWithNames;
SELECT 'other names are kept next to a repeated alias';
SELECT 1 AS x, 1 AS x, number + 1 AS number, * FROM numbers(2) ORDER BY ALL FORMAT TSVWithNames;
SELECT 1 AS x, 2 AS x, toString(number) AS number, * FROM numbers(1) FORMAT TSVWithNames;
SELECT 1 AS x, tuple(2 AS x), number + 1 AS number, * FROM numbers(1) FORMAT TSVWithNames;
SELECT 46 * col1 AS col2, col2, 1 AS x, 2 AS x FROM (SELECT 1 AS col1, 2 AS col2) FORMAT TSVWithNames SETTINGS prefer_column_name_to_alias = 1;
SELECT 1 AS y, 1 AS y, * REPLACE (x + 1 AS x), * REPLACE (x + 2 AS x) FROM (SELECT 1 AS x) FORMAT TSVWithNames;
SELECT 1 AS y, tuple(1 AS y), t.* REPLACE (toUInt8(x + 1) AS x), t.* REPLACE (toUInt8(x + 2) AS x) FROM (SELECT number AS x FROM numbers(1)) AS t FORMAT TSVWithNames;
SELECT 1 AS y, 1 AS y, t.* REPLACE (toUInt8(x + 1) AS x), t.* REPLACE (toUInt8(x + 2) AS x) FROM (SELECT number AS x FROM numbers(1)) AS t WHERE (1 AS y) = 1 FORMAT TSVWithNames;
WITH c + 1 AS b SELECT 1 AS c, 2 AS c, 3 AS b FORMAT TSVWithNames;
WITH a + 1 AS b SELECT 1 AS a, 2 AS a, 3 AS b, tuple(1 AS z), tuple(2 AS z) FORMAT TSVWithNames;
SELECT number FROM (SELECT 1 AS x, 2 AS x, number + 5 AS number, * FROM numbers(1));
SELECT number FROM (SELECT number + 5 AS number, * FROM numbers(1));

SELECT '-- An alias and a column with its name';
SELECT toString(number + 5) AS number, * FROM numbers(2) ORDER BY ALL FORMAT TSVWithNames;
WITH 3 AS "1" SELECT 1, "1" FORMAT TSVWithNames;
SET prefer_column_name_to_alias = 1;
SELECT 46 * col1 AS col2, col2 FROM (SELECT 1 AS col1, 2 AS col2) AS src FORMAT TSVWithNames;
SELECT col2, 46 * col1 AS col2 FROM (SELECT 1 AS col1, 2 AS col2) AS src FORMAT TSVWithNames;
SELECT 46 * col1 AS col2, col2 FROM (SELECT 1 AS col1, toUInt16(2) AS col2) FORMAT TSVWithNames;
SELECT col1 AS col2, col2 FROM (SELECT 1 AS col1, 'a' AS col2) FORMAT TSVWithNames;
SELECT x + 1 AS x, x FROM (SELECT 1 AS x) FORMAT TSVWithNames;
SELECT * FROM (SELECT toUInt64(46 * col1) AS col2, col2 FROM (SELECT number + 1 AS col1, number + 2 AS col2 FROM numbers(2)) AS src) ORDER BY ALL FORMAT TSVWithNames;

SELECT 'JOIN';
SELECT b.k AS k, k FROM (SELECT 1 AS k) AS a LEFT JOIN (SELECT 2 AS k) AS b USING (k) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT b.k AS k, k FROM (SELECT 1 AS k) AS a LEFT JOIN (SELECT 2 AS k) AS b USING (k)) ORDER BY ALL FORMAT TSVWithNames;
SELECT a.k AS k, k FROM (SELECT 1 AS k) AS a FULL OUTER JOIN (SELECT 2 AS k) AS b USING (k) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT a.k AS k, k FROM (SELECT 1 AS k) AS a FULL OUTER JOIN (SELECT 2 AS k) AS b USING (k)) ORDER BY ALL FORMAT TSVWithNames;

DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt8, v UInt8, n Nested(a UInt8)) ENGINE = Memory;
INSERT INTO t VALUES (1, 1, [1]), (2, 0, [2]), (3, 1, [3]);
SELECT b.k AS k, k FROM t AS a LEFT JOIN t AS b ON a.k = b.k AND b.v = 1 ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT b.k AS k, k FROM t AS a LEFT JOIN t AS b ON a.k = b.k AND b.v = 1) ORDER BY ALL FORMAT TSVWithNames;
SELECT b.n AS n, n FROM t AS a LEFT JOIN t AS b ON a.k = b.k AND b.v = 1 ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT b.n AS n, n FROM t AS a LEFT JOIN t AS b ON a.k = b.k AND b.v = 1) ORDER BY ALL FORMAT TSVWithNames;
DROP TABLE t;

SELECT 'remote';
CREATE TABLE t (col1 UInt8, col2 UInt8) ENGINE = Memory;
INSERT INTO t VALUES (1, 2);
SELECT 46 * col1 AS col2, col2 FROM remote('127.0.0.1', currentDatabase(), t) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 0;
SELECT 46 * col1 AS col2, col2 FROM remote('127.0.0.1', currentDatabase(), t) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 1;
SELECT toUInt8(46 * col1) AS col2, col2 FROM remote('127.0.0.1', currentDatabase(), t) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 0;
SELECT toUInt8(46 * col1) AS col2, col2 FROM remote('127.0.0.1', currentDatabase(), t) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 1;
SELECT col1 AS x, toString(col2) AS x FROM remote('127.0.0.1', currentDatabase(), t) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 0;
SELECT col1 AS x, toString(col2) AS x FROM remote('127.0.0.1', currentDatabase(), t) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 1;
DROP TABLE t;

SELECT 'INTERPOLATE fills the column that is not an explicit alias';
SELECT 2 * number AS k, x + 1 AS x, x FROM (SELECT number, number AS x FROM numbers(2)) ORDER BY k WITH FILL INTERPOLATE (x AS x + 10) FORMAT TSVWithNames;
SELECT 2 * number AS k, x + 1 AS x, x, x FROM (SELECT number, number AS x FROM numbers(2)) ORDER BY k WITH FILL INTERPOLATE (x AS x + 10) FORMAT TSVWithNames;
SELECT 2 * number AS k, x + 1 AS x, x FROM (SELECT number, number AS x, number + 100 AS x_1 FROM numbers(2)) ORDER BY k WITH FILL INTERPOLATE (x AS x + 10, x_1 AS x_1 + 100) FORMAT TSVWithNames;
SELECT 2 * number AS k, number + 1 AS number, number FROM remote('127.0.0.1', numbers(2)) ORDER BY k WITH FILL INTERPOLATE (number AS number + 10) FORMAT TSVWithNames SETTINGS prefer_localhost_replica = 0;

SELECT 'the same column twice';
SELECT col2 AS col2, col2 FROM (SELECT 1 AS col1, 2 AS col2) FORMAT TSVWithNames;
SET prefer_column_name_to_alias = 0;
SELECT 46 * col1 AS col2, col2 FROM (SELECT 1 AS col1, 2 AS col2) AS src FORMAT TSVWithNames;

SELECT '-- Columns read by position';
SELECT * FROM (SELECT 1 AS x, 2 AS x) FORMAT TSVWithNames;
SELECT * FROM (SELECT 1 AS x, 'a' AS x) AS t, (SELECT 3 AS x) AS u FORMAT TSVWithNames;
SELECT t.* FROM (SELECT 1 AS k, 2 AS x, 'a' AS x) AS t JOIN (SELECT 1 AS k) AS u USING (k);
SELECT t.* FROM (SELECT 1 AS k, 'a' AS x, * FROM (SELECT 2 AS x)) AS t JOIN (SELECT 1 AS k) AS u USING (k);
SELECT * FROM (SELECT 1 AS x, 'a' AS x, [1, 2] AS arr) ARRAY JOIN arr;
SELECT * EXCEPT (x) FROM (SELECT 1 AS k, 2 AS x, 'a' AS x);
SELECT x, y FROM (SELECT 1 AS x, 'a' AS x) AS t(x, y);
SELECT count() FROM (SELECT 1 AS x, 'a' AS x);
SELECT 1 WHERE (1, 'a') IN (SELECT 1 AS x, 'a' AS x);
SELECT (SELECT 1 AS x, 'a' AS x);
SELECT * FROM (SELECT 1 AS x, 'a' AS x UNION ALL SELECT 2, 'b') ORDER BY ALL;
SELECT * FROM (SELECT 2 AS x, 1 AS x UNION ALL SELECT 1, 2) ORDER BY ALL;
CREATE TABLE t (a UInt64, b String) ENGINE = Memory AS SELECT number AS x, toString(number + 1) AS x FROM numbers(1);
INSERT INTO t SELECT number + 1 AS x, toString(number + 2) AS x FROM numbers(1);
SELECT * FROM t ORDER BY a;
DROP TABLE t;

SELECT '-- Columns read by name';
SELECT x FROM (SELECT 1 AS x, 2 AS x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x.1 FROM (SELECT tuple(1) AS x, tuple('a') AS x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x FROM (SELECT untuple(tuple(1)) AS x, untuple(tuple(2)) AS x); -- { serverError UNKNOWN_IDENTIFIER }
SELECT `x.1` FROM (SELECT untuple(tuple(1)) AS x, untuple(tuple(2)) AS x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT 1 FROM (SELECT 1 AS x, 2 AS x) WHERE x = 1; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT 1 FROM (SELECT 1 AS x, 2 AS x) AS t JOIN (SELECT 1 AS x) AS u USING (x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT t.x FROM (SELECT 1 AS x, 2 AS x) AS t, (SELECT 1 AS x) AS u; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT arrayMap(n -> x, [1]) FROM (SELECT 1 AS x, 'a' AS x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT 1 FROM (SELECT 1 AS x, 'a' AS x) AS t WHERE EXISTS (SELECT 1 FROM numbers(1) WHERE number + 1 = t.x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x FROM (SELECT 'a' AS x, * FROM (SELECT 1 AS x)); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT a FROM (WITH a + 1 AS b SELECT 1 AS a, 2 AS a, 3 AS b); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT c FROM (WITH c + 1 AS b SELECT 1 AS c, 2 AS c, 3 AS b); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT 'through *';
SELECT x FROM (SELECT * FROM (SELECT 1 AS x, 2 AS x)); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x FROM (SELECT * FROM (SELECT 1 AS x, * FROM (SELECT 300 AS x))); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT `toString(x)` FROM (SELECT * APPLY toString FROM (SELECT 1 AS x, 2 AS x)); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x FROM (SELECT t.* FROM (SELECT 1 AS k, 2 AS x, 3 AS x) AS t JOIN (SELECT 1 AS k) AS u USING (k)); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT 'in a query of UNION ALL';
SELECT x FROM (SELECT 1 AS x, 'a' AS x UNION ALL SELECT 2, 'b'); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x FROM (SELECT 1 AS x, 1 AS x UNION ALL SELECT 2 AS x, 3 AS x); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT x FROM (SELECT 1000 AS x, 1000 AS x UNION ALL SELECT 1 AS x, * FROM (SELECT 300 AS x)); -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- A conflict that the query does not read, and columns that are not two explicit aliases';
SELECT c FROM (SELECT *, 'redefined' AS c FROM (SELECT materialize('base') AS c));
SELECT c FROM (SELECT *, 'redefined' AS c FROM (SELECT materialize('base') AS c) UNION ALL SELECT 'a', 'redefined');
SELECT c FROM (SELECT * FROM (SELECT *, 'redefined' AS c FROM (SELECT materialize('base') AS c)));
SELECT x FROM (SELECT 1 AS x, 1 AS x UNION ALL SELECT 2, 3) ORDER BY ALL;
SELECT c FROM (SELECT * EXCEPT (x) FROM (SELECT 'a' AS x, 1 AS c, * FROM (SELECT 1 AS x, 2 AS c)));
SELECT c FROM (SELECT * FROM (SELECT 'a' AS x, 1 AS c, * FROM (SELECT 1 AS x, 2 AS c)));
SELECT c FROM (SELECT 'a' AS x, 1 AS c, * FROM (SELECT 1 AS x, 2 AS c) UNION ALL SELECT 'b', 3, 4, 5) ORDER BY ALL;
SELECT x FROM (WITH 2 AS x SELECT 1 AS x, 1 AS x);
SELECT x FROM (SELECT x AS x, s.x AS x FROM (SELECT 1 AS x) AS s);
SELECT `1` FROM (WITH 3 AS `1` SELECT 1, `1`);
SELECT `1` FROM (SELECT 2 AS `1`, 1);
SELECT k FROM (SELECT 1 AS x, 'a' AS x, 3 AS k);

SELECT '-- Aliases read in the query that defines them';
SELECT 1 AS x, 2 AS x, x; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT number AS x, number + 2 AS x FROM numbers(2) ORDER BY x; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT 1 AS x, 2 AS x WHERE x = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT 'by a definition of an alias that is read';
WITH a + 1 AS b, x + 1 AS b SELECT b, 1 AS a, 1 AS x, 2 AS x; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
WITH x + 1 AS b, a + 1 AS b SELECT b, 1 AS a, 1 AS x, 2 AS x; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
WITH 1 + 1 AS b, a + 1 AS b SELECT b, 1 AS a, 2 AS a; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
WITH 1 + 1 AS b, a + 1 AS b SELECT b, 1 AS a, 1 AS a;
WITH toUInt8(2) AS c, toUInt8(b + 1) AS c, toUInt8(1) AS b, toUInt8(a) AS b SELECT c, 1 AS a, 2 AS a; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
WITH toUInt8(2) AS c, toUInt8(b + 1) AS c, toUInt8(1) AS b, toUInt8(a) AS b SELECT c, 1 AS a, 1 AS a;
SELECT 'in USING and INTERPOLATE';
SELECT a + 1 AS b, a + 2 AS b FROM (SELECT 1 AS a) AS t1 JOIN (SELECT 2 AS b) AS t2 USING (b) SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT n AS k, n + 1 AS k FROM (SELECT 1 AS k, 1 AS n) AS a JOIN (SELECT 1 AS k) AS b USING (k) SETTINGS analyzer_compatibility_join_using_top_level_identifier = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT number AS n, 1 AS x, 2 AS x FROM numbers(2) ORDER BY n WITH FILL TO 4 INTERPOLATE (x); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT number AS n, 1 AS x, 2 AS x FROM numbers(2) ORDER BY n WITH FILL TO 4 INTERPOLATE (x AS x + 1); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT 2 * number AS k, x + 1 AS x, 'a' AS z, toString(x) AS x FROM (SELECT number, number AS x FROM numbers(2)) ORDER BY k WITH FILL INTERPOLATE (x AS x + 10) SETTINGS prefer_column_name_to_alias = 1; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT '-- DISTINCT';
SELECT DISTINCT number DIV 2 AS x, toString(number) AS x FROM numbers(2) ORDER BY ALL FORMAT TSVWithNames;
SELECT 'UNION';
SELECT * FROM (SELECT number DIV 2 AS x, number AS x FROM numbers(2) UNION DISTINCT SELECT 0, 0) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT toUInt8(1) AS x, toString(number) AS x FROM numbers(2) UNION DISTINCT SELECT 1, '0') ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT number DIV 2 AS number, * FROM numbers(2) UNION DISTINCT SELECT 0, 0) ORDER BY ALL FORMAT TSVWithNames;
SELECT 'INTERSECT and EXCEPT';
SET rewrite_intersect_except_distinct_to_join = 0;
SELECT * FROM (SELECT number DIV 2 AS x, number AS x FROM numbers(2) INTERSECT DISTINCT SELECT number DIV 2, number FROM numbers(2)) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT number DIV 2 AS x, number AS x FROM numbers(2) EXCEPT DISTINCT SELECT 9, 9) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT number DIV 2 AS number, * FROM numbers(2) INTERSECT DISTINCT SELECT number DIV 2, number FROM numbers(2)) ORDER BY ALL FORMAT TSVWithNames;
SET rewrite_intersect_except_distinct_to_join = 1;
SELECT * FROM (SELECT number DIV 2 AS x, number AS x FROM numbers(2) INTERSECT DISTINCT SELECT number DIV 2, number FROM numbers(2)) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT number DIV 2 AS x, number AS x FROM numbers(2) EXCEPT DISTINCT SELECT 9, 9) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM (SELECT number DIV 2 AS number, * FROM numbers(2) INTERSECT DISTINCT SELECT number DIV 2, number FROM numbers(2)) ORDER BY ALL FORMAT TSVWithNames;

SELECT '-- Views';
DROP VIEW IF EXISTS v;
CREATE TABLE t (number UInt64) ENGINE = Memory;
CREATE VIEW v (x UInt64) AS SELECT number AS x, number + 10 AS x FROM numbers(2);
SELECT x FROM v; -- { serverError AMBIGUOUS_IDENTIFIER }
DROP VIEW v;
SELECT 'a materialized view finds the columns by name';
CREATE MATERIALIZED VIEW mv (number String) ENGINE = Memory AS SELECT number AS number, toString(number) || 'z' AS number FROM t; -- { serverError AMBIGUOUS_COLUMN_NAME }
CREATE MATERIALIZED VIEW mv (number String) ENGINE = Memory AS SELECT * FROM (SELECT number AS number, toString(number) || 'z' AS number FROM t); -- { serverError AMBIGUOUS_COLUMN_NAME }
CREATE MATERIALIZED VIEW mv (a String) ENGINE = Memory AS SELECT 'z' AS a, * FROM (SELECT number AS a FROM t); -- { serverError AMBIGUOUS_COLUMN_NAME }
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR APPEND (x UInt64) ENGINE = Memory AS SELECT number AS x, number + 1 AS x FROM t; -- { serverError AMBIGUOUS_COLUMN_NAME }
SET allow_materialized_view_with_bad_select = 1;
CREATE MATERIALIZED VIEW mv (x UInt64) ENGINE = Memory AS SELECT number AS x, number + 10 AS x FROM t;
SET allow_materialized_view_with_bad_select = 0;
INSERT INTO t VALUES (1); -- { serverError AMBIGUOUS_COLUMN_NAME }
INSERT INTO t SETTINGS inject_random_order_for_select_without_order_by = 1 VALUES (1); -- { serverError AMBIGUOUS_COLUMN_NAME }
SELECT count() FROM mv;
DROP TABLE mv;
DROP TABLE t;

SELECT '-- An index expression with the name of a column of the table';
CREATE TABLE t (a UInt64, b UInt64, `plus(a, b)` String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t VALUES (1, 2, 's');
SET allow_suspicious_indices = 1;
ALTER TABLE t ADD INDEX i a + b TYPE minmax;
INSERT INTO t SELECT 1, 2, 's'; -- { serverError AMBIGUOUS_COLUMN_NAME }
SELECT a + b, `plus(a, b)` FROM t;
DROP TABLE t;

SELECT '-- A dictionary finds its attributes by name, or all of them by position';
CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS id, number + 10 AS v, toString(number) AS v FROM numbers(2)')) LAYOUT(FLAT()) LIFETIME(0);
SELECT * FROM d; -- { serverError AMBIGUOUS_COLUMN_NAME }
DROP DICTIONARY d;
CREATE DICTIONARY d (id UInt64, v String) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT number AS a, toString(number + 10) AS a FROM numbers(2)')) LAYOUT(FLAT()) LIFETIME(0);
SELECT * FROM d ORDER BY id;
DROP DICTIONARY d;

SELECT '-- Formats that use the names';
SELECT 1 AS x, 'a' AS x FORMAT Template SETTINGS format_template_row_format = '${x:CSV}'; -- { clientError AMBIGUOUS_COLUMN_NAME }
SELECT 'm' AS name, 1. AS value, 'z' AS value FORMAT Prometheus; -- { clientError AMBIGUOUS_COLUMN_NAME }
SELECT 'k' AS n, 5 AS n FORMAT JSONObjectEachRow SETTINGS format_json_object_each_row_column_for_object_name = 'n'; -- { clientError AMBIGUOUS_COLUMN_NAME }
SELECT number AS x, toString(number) AS x, number AS y FROM numbers(3) FORMAT Chart SETTINGS chart_x = 'x', chart_y = 'y'; -- { clientError AMBIGUOUS_COLUMN_NAME }
SELECT number AS k, number AS x, toString(number) AS x, number AS y FROM numbers(3) FORMAT Chart SETTINGS chart_x = 'k', chart_y = 'y, x'; -- { clientError AMBIGUOUS_COLUMN_NAME }
SELECT *, 'redefined' AS c FROM (SELECT materialize('base') AS c) FORMAT Template SETTINGS format_template_row_format = '${c:CSV}';
