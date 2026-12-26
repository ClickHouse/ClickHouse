-- a subquery whose columns are all unused keeps its smallest stored column, not the first one

DROP TABLE IF EXISTS m_smallest;
DROP VIEW IF EXISTS v_smallest;
DROP TABLE IF EXISTS t_smallest;
CREATE TABLE t_smallest (s String, id UInt8, h64 UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_smallest SELECT repeat('x', 1000), number, number FROM numbers(1000);
CREATE VIEW v_smallest AS SELECT toString(id) AS k, cityHash64(s) AS h FROM t_smallest;
CREATE TABLE m_smallest (k String, h UInt64) ENGINE = Merge(currentDatabase(), '^v_smallest$');
ALTER TABLE t_smallest ADD COLUMN dk String DEFAULT toString(id), ADD COLUMN d UInt64 DEFAULT cityHash64(s);

-- s takes 1 MB, so a query that reads it exceeds the limit
SET max_bytes_to_read = 100000;

SELECT 'stored columns';
SELECT count() FROM (SELECT s, id FROM t_smallest WHERE id < 100) SETTINGS query_plan_remove_unused_columns = 0;
SELECT count() FROM (SELECT s, id FROM t_smallest LIMIT 1 BY id);
SELECT count() FROM (SELECT s, id FROM t_smallest UNION ALL SELECT s, id FROM t_smallest) SETTINGS query_plan_remove_unused_columns = 0;

SELECT 'a computed column has a smaller type but needs s';
SELECT count() FROM (SELECT toString(id) AS k, cityHash64(s) AS h FROM t_smallest) SETTINGS query_plan_remove_unused_columns = 0;
SELECT count() FROM (SELECT toString(id) AS k, uniqExact(s) AS u FROM t_smallest GROUP BY k);
SELECT count() FROM (SELECT toString(id) AS k, max(cityHash64(s)) OVER () AS m FROM t_smallest);
SELECT count() FROM (SELECT toString(id) AS k, id AS h FROM t_smallest UNION ALL SELECT toString(id), cityHash64(s) FROM t_smallest) SETTINGS query_plan_remove_unused_columns = 0;
SELECT count() FROM (SELECT toString(id) AS k, cityHash64(s), h64 AS `cityHash64(s)` FROM t_smallest LIMIT 1 BY k);
SELECT count() FROM (SELECT k, h FROM v_smallest LIMIT 1 BY k);
SELECT count() FROM (SELECT k, h FROM m_smallest LIMIT 1 BY k);
SELECT count() FROM (SELECT dk, d FROM t_smallest LIMIT 1 BY dk);

SELECT 'a column of the outer query';
SELECT count() FROM t_smallest AS o WHERE EXISTS (SELECT toString(id) AS k, o.id FROM t_smallest LIMIT 1 BY k);

DROP TABLE m_smallest;
DROP VIEW v_smallest;
DROP TABLE t_smallest;
