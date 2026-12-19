-- `ALTER TABLE ... MODIFY COLUMN` of a `Memory` table keeps the old blocks under the old type: a subcolumn must not be
-- pushed into a subquery reading such a table, because the direct read of the subcolumn loses the conversion of the parent.
-- https://github.com/ClickHouse/ClickHouse/issues/127321

SET enable_analyzer = 1;
SET optimize_push_subcolumns_into_subqueries = 1;

DROP TABLE IF EXISTS t_line;
CREATE TABLE t_line (p LineString) ENGINE = Memory;
INSERT INTO t_line VALUES ([(0, 0), (1, 1), (2, 2)]);
ALTER TABLE t_line MODIFY COLUMN p MultiLineString;

SELECT p.size0 FROM (SELECT p FROM t_line) SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT p.size0 FROM (SELECT p FROM t_line);
WITH foo AS (SELECT p FROM t_line) SELECT p.size0 FROM foo;
SELECT p.size0 FROM (SELECT p FROM (SELECT p FROM t_line));

DROP TABLE t_line;

DROP TABLE IF EXISTS t_poly;
CREATE TABLE t_poly (p Polygon, a Array(LineString)) ENGINE = Memory;
INSERT INTO t_poly VALUES ([[(0, 0), (1, 0), (1, 1)], [(0, 0), (0, 1)]], [[(0, 0), (1, 1), (2, 2)]]);
ALTER TABLE t_poly MODIFY COLUMN p MultiPolygon;
ALTER TABLE t_poly MODIFY COLUMN a Array(MultiLineString);

SELECT p.size0, p.size1, a.size0, a.size1 FROM (SELECT p, a FROM t_poly) SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT p.size0, p.size1, a.size0, a.size1 FROM (SELECT p, a FROM t_poly);

-- New blocks are inserted under the new type, the old ones are still there.
INSERT INTO t_poly VALUES ([[[(0, 0), (1, 0)]]], [[[(0, 0)]]]);
SELECT p.size0, p.size1, a.size0, a.size1 FROM (SELECT p, a FROM t_poly) ORDER BY ALL SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT p.size0, p.size1, a.size0, a.size1 FROM (SELECT p, a FROM t_poly) ORDER BY ALL;

DROP TABLE t_poly;

-- Without a type change the subcolumn is still pushed down.
DROP TABLE IF EXISTS t_tup;
CREATE TABLE t_tup (tup Tuple(a UInt32, b String)) ENGINE = Memory;
INSERT INTO t_tup VALUES ((1, 'x'));
SELECT count() FROM (EXPLAIN QUERY TREE SELECT tup.a FROM (SELECT tup FROM t_tup)) WHERE explain LIKE '%column_name: tup.a,%';
SELECT tup.a FROM (SELECT tup FROM t_tup);
DROP TABLE t_tup;
