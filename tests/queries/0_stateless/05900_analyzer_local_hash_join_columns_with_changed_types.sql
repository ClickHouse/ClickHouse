-- The columns that change the type after `JOIN` (`join_use_nulls`, a supertype of a `USING` column) are kept in a map
-- with the comparison of the column sources by identity.
-- The two sides of the join are the same table, so their columns have column sources with the same content.

SET enable_analyzer = 1;
SET join_use_nulls = 1;

DROP TABLE IF EXISTS t_changed_types;
CREATE TABLE t_changed_types (x UInt8, y UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_changed_types VALUES (1, 10), (2, 20);

SELECT 'join_use_nulls';

SELECT l.y, r.y, toTypeName(l.y), toTypeName(r.y)
FROM t_changed_types AS l LEFT JOIN t_changed_types AS r ON l.x + 1 = r.x
ORDER BY ALL;

SELECT 'unqualified column of both sides';

-- `y` is found in the two sides. The column of the right side is `Nullable`, and it is compared in its original type.
SELECT y, toTypeName(y)
FROM t_changed_types AS l LEFT JOIN t_changed_types AS r ON l.x + 1 = r.x
ORDER BY ALL;

SELECT 'USING with a supertype';

SELECT x, l.x, r.x, toTypeName(x), toTypeName(l.x), toTypeName(r.x)
FROM t_changed_types AS l FULL JOIN (SELECT toUInt16(x + 1) AS x, y FROM t_changed_types) AS r USING (x)
ORDER BY ALL;

SELECT 'PREWHERE';

-- The columns in `PREWHERE` keep the types that they have in the table.
SELECT x, l.y, r.y, toTypeName(x)
FROM t_changed_types AS l LEFT JOIN (SELECT toUInt16(x + 1) AS x, y FROM t_changed_types) AS r USING (x)
PREWHERE x = 2
ORDER BY ALL;

SELECT x + 1 AS b, toTypeName(b), r.y
FROM t_changed_types AS l LEFT JOIN (SELECT toUInt16(x + 1) AS x, y FROM t_changed_types) AS r USING (x)
PREWHERE b = 2
ORDER BY ALL;

SELECT 'table expressions without aliases';

-- `COLUMNS('^y$')` expands to `y` of the left table and `y` of the right table. Only the right one becomes `Nullable`.
SELECT COLUMNS('^y$') APPLY toTypeName
FROM t_changed_types LEFT JOIN {CLICKHOUSE_DATABASE:Identifier}.t_changed_types ON 0
ORDER BY ALL;

SELECT COLUMNS('^y$') APPLY toTypeName
FROM t_changed_types LEFT JOIN {CLICKHOUSE_DATABASE:Identifier}.t_changed_types ON 0
PREWHERE y = 10
ORDER BY ALL;

DROP TABLE t_changed_types;
