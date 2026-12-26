-- a subquery whose columns are all unused keeps a constant, so only the cheapest column is read

DROP TABLE IF EXISTS t_unused;
CREATE TABLE t_unused (s String, id UInt8, `n.a` Array(UInt8), `n.c` Array(UInt8)) ENGINE = MergeTree ORDER BY tuple() SETTINGS share_nested_offsets = 0;
INSERT INTO t_unused SELECT repeat('x', 1000), number, [1], [1, 2] FROM numbers(1000);

-- s takes 1 MB, so a query that reads it exceeds the limit
SET max_bytes_to_read = 100000, query_plan_remove_unused_columns = 0;

SELECT count() FROM (SELECT * FROM (SELECT s, id FROM t_unused WHERE id < 100)) AS sub(a, b);
SELECT count() FROM (SELECT cityHash64(s) FROM t_unused LIMIT 1 BY id UNION ALL SELECT uniqExact(s) FROM t_unused GROUP BY id);

-- the column decides which array is joined
SELECT count() FROM (SELECT c FROM (SELECT n.a AS a, n.c AS c FROM t_unused ARRAY JOIN n));

DROP TABLE t_unused;
