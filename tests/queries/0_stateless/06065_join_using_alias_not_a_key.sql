-- With `analyzer_compatibility_join_using_top_level_identifier` an alias that cannot be a key of the left table
-- is skipped, and the `USING` identifier is resolved from the left table, as without the setting.

DROP TABLE IF EXISTS t_l;
DROP TABLE IF EXISTS t_r;

CREATE TABLE t_l (id Int16, name String, age Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_r (id Int16, name String, age Int16, x Int16) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_l SELECT * FROM values((1, 'John', 33), (2, 'Ksenia', 48), (3, 'Alice', 50));
INSERT INTO t_r SELECT * FROM values((2, 'Ksenia', 48, 7), (3, 'Alice', 51, 8), (4, 'Bob', 20, 9));

SET analyzer_compatibility_join_using_top_level_identifier = 1;

SELECT 'both sides';
SELECT coalesce(l.id, r.id) AS id FROM t_l AS l FULL JOIN t_r AS r USING (id) ORDER BY id SETTINGS join_use_nulls = 1;
SELECT if(l.id = 0, r.id, l.id) AS id FROM t_l AS l FULL JOIN t_r AS r USING (id) ORDER BY id;
SELECT l.id + r.age AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT arrayJoin([l.id, r.id]) AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;

SELECT 'right side';
SELECT r.id AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT x + 1 AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT ifNull(r.id, l.id) AS id FROM t_l AS l LEFT JOIN (SELECT id FROM t_r) AS r USING (id) ORDER BY id;
SELECT arraySum(arrayMap(v -> v + r.x, [l.id])) AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT r.id AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id SETTINGS allow_correlated_subqueries = 0;

SELECT 'right side of the outermost JOIN';
SELECT r.age AS id, l.id, m.id FROM t_l AS l JOIN t_r AS m ON l.id = m.id JOIN t_r AS r USING (id) ORDER BY ALL;

SELECT 'aggregate function';
SELECT max(l.id) AS id FROM t_l AS l JOIN t_r AS r USING (id);
SELECT count() AS id FROM t_l AS l JOIN t_r AS r USING (id);
SELECT id, any(l.name) AS name FROM t_l AS l JOIN t_r AS r USING (id, name) GROUP BY id ORDER BY id;
SELECT id, toString(max(l.age) AS age) AS s FROM t_l AS l JOIN t_r AS r USING (id, age) GROUP BY id ORDER BY id;
WITH max(l.age) AS age SELECT id, age FROM t_l AS l JOIN t_r AS r USING (id, age) GROUP BY id ORDER BY id;

SELECT 'window function';
SELECT row_number() OVER (ORDER BY l.id) AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT max(l.id) OVER () AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT row_number() OVER w AS id FROM t_l AS l JOIN t_r AS r USING (id) WINDOW w AS (ORDER BY l.id) ORDER BY id;

SELECT 'through another alias';
WITH count() AS n SELECT n AS id FROM t_l AS l JOIN t_r AS r USING (id);
SELECT r.id AS y, y + 1 AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
WITH (v -> v + r.x) AS f SELECT f(l.id) AS id FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;

SELECT 'an expression over the left table is the key';
SELECT l.id + 1 AS id, r.name FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;
SELECT l.id + 1 AS y, y + 1 AS id, r.name FROM t_l AS l JOIN t_r AS r USING (id) ORDER BY id;

SELECT 'no column in the left table';
SELECT r.x AS k FROM t_l AS l JOIN (SELECT x, x AS k FROM t_r) AS r USING (k); -- { serverError UNKNOWN_IDENTIFIER }
SELECT max(l.id) AS k FROM t_l AS l JOIN (SELECT id AS k FROM t_r) AS r USING (k); -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_l;
DROP TABLE t_r;
