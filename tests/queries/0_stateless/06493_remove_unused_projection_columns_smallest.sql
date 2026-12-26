-- a subquery whose columns are all unused keeps its smallest stored column, not the first one

DROP VIEW IF EXISTS v_smallest;
DROP TABLE IF EXISTS t_smallest;
CREATE TABLE t_smallest (s String, id UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_smallest SELECT repeat('x', 1000), number FROM numbers(1000);
ALTER TABLE t_smallest ADD COLUMN dk String DEFAULT toString(id), ADD COLUMN d UInt64 DEFAULT cityHash64(s);
CREATE VIEW v_smallest AS SELECT toString(id) AS k, cityHash64(s) AS h FROM t_smallest;

-- s takes 1 MB, so a query that reads it exceeds the limit
SET max_bytes_to_read = 100000, query_plan_remove_unused_columns = 0;

SELECT count() FROM (SELECT s, id FROM t_smallest LIMIT 1 BY id);
SELECT count() FROM (SELECT s, id FROM t_smallest UNION ALL SELECT s, id FROM t_smallest);

-- the second column has a smaller type but needs s
SELECT count() FROM (SELECT toString(id), cityHash64(s) FROM t_smallest);
SELECT count() FROM (SELECT toString(id), id FROM t_smallest UNION ALL SELECT toString(id), cityHash64(s) FROM t_smallest);
SELECT count() FROM (SELECT k, h FROM v_smallest LIMIT 1 BY k);
SELECT count() FROM (SELECT dk, d FROM t_smallest LIMIT 1 BY dk);

-- the second column belongs to the outer query
SELECT count() FROM t_smallest AS o WHERE EXISTS (SELECT toString(id) AS k, o.id FROM t_smallest LIMIT 1 BY k);

DROP VIEW v_smallest;
DROP TABLE t_smallest;
