-- a subquery whose columns are all unused keeps a constant, so only the cheapest column is read

DROP TABLE IF EXISTS t_unused;
DROP TABLE IF EXISTS t_nested;
CREATE TABLE t_unused (s String, id UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_unused SELECT repeat('x', 1000), number FROM numbers(1000);

-- s takes 1 MB, so a query that reads it exceeds the limit
SET max_bytes_to_read = 100000, query_plan_remove_unused_columns = 0;

SELECT count() FROM (SELECT s, id FROM t_unused WHERE id < 100);
SELECT count() FROM (SELECT cityHash64(s), id FROM t_unused LIMIT 1 BY id);
SELECT count() FROM (SELECT uniqExact(s) FROM t_unused GROUP BY id);
SELECT count() FROM (SELECT * FROM (SELECT s, id FROM t_unused WHERE id < 100));
SELECT count() FROM (SELECT s, id FROM t_unused WHERE id < 100 UNION ALL SELECT toString(id), s FROM t_unused WHERE id < 100);
SELECT count() FROM (SELECT s, id FROM t_unused WHERE id < 100) AS sub(a, b);
SELECT count() FROM t_unused AS o WHERE EXISTS (SELECT s, o.id FROM t_unused LIMIT 1 BY id);

-- the column decides which array is joined, and the arrays have different sizes
CREATE TABLE t_nested (`n.a` Array(UInt8), `n.c` Array(UInt8)) ENGINE = MergeTree ORDER BY tuple() SETTINGS share_nested_offsets = 0;
INSERT INTO t_nested VALUES ([1, 2], [5]), ([7], [9, 10, 11]);
SELECT count() FROM (SELECT n.c FROM t_nested ARRAY JOIN n);
SELECT count() FROM (SELECT c FROM (SELECT n.a AS a, n.c AS c FROM t_nested ARRAY JOIN n));

-- INTERPOLATE uses the column
SELECT count() FROM (SELECT [id] AS a, id AS k FROM t_unused WHERE id < 4 ORDER BY k WITH FILL FROM 0 TO 10 INTERPOLATE (a AS arrayConcat(a, [1])));

DROP TABLE t_nested;
DROP TABLE t_unused;
