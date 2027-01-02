-- A subcolumn is not pushed into a subquery when the subquery still reads a column it is a part of,
-- e.g. another projection column that is a parent of it: reading both prunes nothing.

DROP TABLE IF EXISTS t_overlap;

CREATE TABLE t_overlap (id UInt64, tt Tuple(x Tuple(a String, b UInt64), y String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_overlap SELECT number, ((toString(number), number), toString(number * 2)) FROM numbers(10);

SET optimize_push_subcolumns_into_subqueries = 1;

SELECT 'nested parent is pushed down for another column';
SELECT countIf(explain LIKE '%column_name: tt.x.a,%')
FROM (EXPLAIN QUERY TREE SELECT sum(cityHash64(getSubcolumn(tt, 'x'))), sum(length(getSubcolumn(tt.x, 'a'))) FROM (SELECT tt, tt.x FROM t_overlap));
SELECT sum(cityHash64(getSubcolumn(tt, 'x'))), sum(length(getSubcolumn(tt.x, 'a'))) FROM (SELECT tt, tt.x FROM t_overlap);
SELECT sum(cityHash64(getSubcolumn(tt, 'x'))), sum(length(getSubcolumn(tt.x, 'a'))) FROM (SELECT tt, tt.x FROM t_overlap) SETTINGS optimize_push_subcolumns_into_subqueries = 0;

SELECT 'parent is used by the subquery';
SELECT countIf(explain LIKE '%column_name: tt.x.a,%')
FROM (EXPLAIN QUERY TREE SELECT sum(length(getSubcolumn(tt.x, 'a'))) FROM (SELECT tt.x FROM t_overlap WHERE cityHash64(tt) > 0));
SELECT sum(length(getSubcolumn(tt.x, 'a'))) FROM (SELECT tt.x FROM t_overlap WHERE cityHash64(tt) > 0);

SELECT 'parent stays in the projection';
SELECT countIf(explain LIKE '%column_name: tt.x.a,%')
FROM (EXPLAIN QUERY TREE SELECT cityHash64(tt), getSubcolumn(tt.x, 'a') FROM (SELECT tt, tt.x FROM t_overlap) ORDER BY ALL);
SELECT cityHash64(tt), getSubcolumn(tt.x, 'a') FROM (SELECT tt, tt.x FROM t_overlap) ORDER BY ALL LIMIT 3;

SELECT 'disjoint subcolumns are still pushed down';
SELECT countIf(explain LIKE '%column_name: tt.x.a,%'), countIf(explain LIKE '%column_name: tt.y,%')
FROM (EXPLAIN QUERY TREE SELECT sum(length(getSubcolumn(tt.x, 'a'))), sum(length(getSubcolumn(tt, 'y'))) FROM (SELECT tt, tt.x FROM t_overlap));
SELECT sum(length(getSubcolumn(tt.x, 'a'))), sum(length(getSubcolumn(tt, 'y'))) FROM (SELECT tt, tt.x FROM t_overlap);

DROP TABLE t_overlap;
