-- a subquery whose columns are all unused keeps its smallest table column, not the first one

DROP TABLE IF EXISTS t_smallest;
CREATE TABLE t_smallest (s String, id UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_smallest SELECT repeat('x', 1000), number FROM numbers(1000);

-- s takes 1 MB, so a query that reads it exceeds the limit
SET max_bytes_to_read = 100000;

SELECT 'table columns';
SELECT count() FROM (SELECT s, id FROM t_smallest WHERE id < 100) SETTINGS query_plan_remove_unused_columns = 0;
SELECT count() FROM (SELECT s, id FROM t_smallest LIMIT 1 BY id);
SELECT count() FROM (SELECT s, id FROM t_smallest UNION ALL SELECT s, id FROM t_smallest) SETTINGS query_plan_remove_unused_columns = 0;

SELECT 'a computed column has a smaller type but needs s';
SELECT count() FROM (SELECT toString(id) AS k, cityHash64(s) AS h FROM t_smallest) SETTINGS query_plan_remove_unused_columns = 0;
SELECT count() FROM (SELECT toString(id) AS k, uniqExact(s) AS u FROM t_smallest GROUP BY k);
SELECT count() FROM (SELECT toString(id) AS k, max(cityHash64(s)) OVER () AS m FROM t_smallest);
SELECT count() FROM (SELECT toString(id) AS k, id AS h FROM t_smallest UNION ALL SELECT toString(id), cityHash64(s) FROM t_smallest) SETTINGS query_plan_remove_unused_columns = 0;

SELECT 'a column of the outer query';
SELECT count() FROM t_smallest AS o WHERE EXISTS (SELECT toString(id) AS k, o.id FROM t_smallest LIMIT 1 BY k);

DROP TABLE t_smallest;
