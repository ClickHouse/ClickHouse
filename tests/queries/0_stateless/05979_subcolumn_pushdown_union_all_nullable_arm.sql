-- The non-nullable arm gains its null subcolumn after conversion.
-- Arm column names and scalar-subquery depth can prevent the `UNION ALL` rewrite.

SET enable_analyzer = 1;
SET optimize_push_subcolumns_into_subqueries = 1;

DROP TABLE IF EXISTS t_nullable;
CREATE TABLE t_nullable (id UInt8, n Nullable(UInt8)) ENGINE = Memory;
INSERT INTO t_nullable VALUES (1, NULL), (2, 7);

SELECT 'nullable union';
SELECT id, n.null FROM (SELECT id, n FROM t_nullable UNION ALL SELECT toUInt8(3), toUInt8(9)) ORDER BY id;
SELECT id, n.null FROM (SELECT id, n FROM t_nullable UNION ALL SELECT toUInt8(3), toUInt8(9)) ORDER BY id
SETTINGS optimize_push_subcolumns_into_subqueries = 0;

SELECT 'nullable arm reads the subcolumn';
SELECT countIf(explain LIKE '%column_name: n.null,%') > 0, countIf(explain LIKE '%column_name: n,%')
FROM
(
    EXPLAIN QUERY TREE
    SELECT n.null FROM (SELECT n FROM t_nullable UNION ALL SELECT toUInt8(9))
);

SELECT 'subcolumn name in another arm';
SELECT countIf(explain LIKE '%column_name: n,%') > 0
FROM
(
    EXPLAIN QUERY TREE
    SELECT id, n.null FROM (SELECT id, n FROM t_nullable UNION ALL SELECT toUInt8(3) AS `n.null`, toUInt8(9))
);

SELECT 'scalar subquery depth limit';
SELECT (SELECT sum(n.null) FROM (SELECT n FROM t_nullable UNION ALL SELECT n FROM t_nullable))
SETTINGS max_subquery_depth = 2;

DROP TABLE t_nullable;
