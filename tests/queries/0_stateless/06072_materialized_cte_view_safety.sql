SET enable_materialized_cte = 1;

-- Incompatible bindings keep the entire group expanded, even the two uses with `k = 2`.
CREATE VIEW v_bindings AS
WITH 1 AS k, m AS MATERIALIZED (SELECT k AS x, generateUUIDv4() AS u)
SELECT p.x AS first_x, q.x AS second_x, p.same AS same
FROM (WITH 2 AS k SELECT a.x AS x, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b) AS p
CROSS JOIN (WITH 3 AS k SELECT x FROM m) AS q;
SELECT * FROM v_bindings;
DROP VIEW v_bindings;

-- `DateTime` types compare equal across time zones, but `toHour` depends on the zone.
CREATE VIEW v_zone AS
WITH toDateTime(0, 'UTC') AS k, m AS MATERIALIZED (SELECT toHour(materialize(k)) AS h)
SELECT a.h AS utc, b.h AS tokyo
FROM (WITH toDateTime(0, 'UTC') AS k SELECT h FROM m) AS a
CROSS JOIN (WITH toDateTime(0, 'Asia/Tokyo') AS k SELECT h FROM m) AS b;
SELECT * FROM v_zone;
DROP VIEW v_zone;

-- The resolved bodies look identical, but the two readers inherit different filters.
CREATE TABLE src (x UInt64) ENGINE = Memory;
INSERT INTO src VALUES (1), (2);
CREATE VIEW v_filters AS
WITH m AS MATERIALIZED (SELECT x FROM src)
SELECT a.x AS first_x, b.x AS second_x
FROM (SELECT x FROM m SETTINGS additional_table_filters = {'src': 'x = 1'}) AS a
CROSS JOIN (SELECT x FROM m SETTINGS additional_table_filters = {'src': 'x = 2'}) AS b;
SELECT * FROM v_filters;
DROP VIEW v_filters;

-- A filter on a table alias must not start matching a new temporary table reader.
CREATE VIEW v_reader_filter AS
WITH m AS MATERIALIZED (SELECT x FROM src)
SELECT count() AS n FROM m AS a CROSS JOIN m AS b
SETTINGS additional_table_filters = {'a': 'x = 1'};
SELECT * FROM v_reader_filter;
DROP VIEW v_reader_filter;
DROP TABLE src;

-- A temporary table would reject duplicate column names even before single-use inlining.
CREATE VIEW v_duplicate AS
WITH m AS MATERIALIZED (SELECT 1 AS x, 1 AS x)
SELECT count() AS n FROM m;
SELECT * FROM v_duplicate;
DROP VIEW v_duplicate;

CREATE VIEW v_duplicate_reused AS
WITH m AS MATERIALIZED (SELECT 1 AS x, 1 AS x, generateUUIDv4() AS u)
SELECT a.u = b.u AS same FROM m AS a CROSS JOIN m AS b;
SELECT * FROM v_duplicate_reused;
DROP VIEW v_duplicate_reused;

CREATE VIEW v_columns AS
WITH m AS MATERIALIZED (SELECT 1 AS x, 2 AS y)
SELECT a.x, b.c1, b.c2 FROM m AS a CROSS JOIN m AS b(c1, c2);
SELECT * FROM v_columns;
DROP VIEW v_columns;

-- Correlation is only visible at the reference site inside the scalar subquery.
CREATE VIEW v_correlated AS
WITH m AS MATERIALIZED (SELECT x AS y)
SELECT x, (SELECT max(y) FROM m) AS v FROM (SELECT number AS x FROM numbers(3));
SELECT * FROM v_correlated ORDER BY x;
DROP VIEW v_correlated;

-- Storing just the ordinary rows would lose the totals propagated by the inner query.
CREATE VIEW v_totals AS
WITH m AS MATERIALIZED
(
    SELECT * FROM (SELECT number AS x, count() AS n FROM numbers(2) GROUP BY x WITH TOTALS)
)
SELECT a.x AS x, a.n AS n FROM m AS a INNER JOIN m AS b ON a.x = b.x;
SELECT * FROM v_totals ORDER BY x;
DROP VIEW v_totals;
