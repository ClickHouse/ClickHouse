-- Under `analyzer_alias_hides_table_name`, the probe that infers the type of an outer alias shares the built
-- query-stable functions (`randConstant`) with the query, also when resolving the alias calls back into the query
-- analyzer, e.g. for a storage `ALIAS` column. Otherwise the probe and the query could build different values of
-- `randConstant`, and the probe could decide about the alias type differently from the query.

SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS u;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);
CREATE TABLE u (id UInt64, n UInt64 ALIAS randConstant()) ENGINE = Memory;
INSERT INTO u (id) VALUES (1);

-- The subquery first.
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(toTypeName(t) LIKE '%val UInt64%', 2, 0) FROM u;

-- The type first.
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;
WITH CAST(tuple(10 + n * 0), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(toTypeName(t) LIKE '%val UInt64%', 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val) FROM u;

DROP TABLE u;
DROP TABLE t;
