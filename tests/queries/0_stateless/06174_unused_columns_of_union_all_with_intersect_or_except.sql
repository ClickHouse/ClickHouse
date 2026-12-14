-- A union with `INTERSECT` or `EXCEPT` keeps all its columns: a column that is not read still decides which rows
-- the union returns. When such a union was one of the queries of a `UNION ALL`, the unused columns were removed
-- only from the other queries of the `UNION ALL`, and its queries had a different number of columns.
-- https://github.com/ClickHouse/ClickHouse/issues/103106

SELECT 'EXCEPT ALL, no column is read';
SELECT count() FROM ((SELECT 1 AS a, 2 AS b EXCEPT ALL SELECT 3 AS a, 4 AS b) UNION ALL (SELECT 5 AS a, 6 AS b));

SELECT 'INTERSECT ALL, one column is read';
SELECT a FROM ((SELECT 1 AS a, 2 AS b INTERSECT ALL SELECT 1, 2) UNION ALL SELECT 3, 4) ORDER BY a;

SELECT 'The column that is not read decides the result';
SELECT a FROM ((SELECT 1 AS a, 2 AS b INTERSECT ALL SELECT 1, 3) UNION ALL SELECT 3, 4) ORDER BY a;
SELECT a FROM ((SELECT 1 AS a, 2 AS b EXCEPT ALL SELECT 1, 3) UNION ALL SELECT 3, 4) ORDER BY a;
SELECT a FROM ((SELECT 1 AS a, 2 AS b EXCEPT ALL SELECT 1, 2) UNION ALL SELECT 3, 4) ORDER BY a;

SELECT 'The union with INTERSECT is not the first query';
SELECT a FROM (SELECT 3 AS a, 4 AS b UNION ALL (SELECT 1 AS a, 2 AS b INTERSECT ALL SELECT 1, 2)) ORDER BY a;

SELECT 'DISTINCT modes';
SELECT a FROM ((SELECT 1 AS a, 2 AS b INTERSECT DISTINCT SELECT 1, 2) UNION ALL SELECT 3, 4) ORDER BY a;
SELECT a FROM ((SELECT 1 AS a, 2 AS b EXCEPT DISTINCT SELECT 1, 3) UNION ALL SELECT 3, 4) ORDER BY a;

SELECT 'The column is not used anymore only after the other optimizations';
SELECT if(1, a, b) AS x FROM ((SELECT 1 AS a, 2 AS b INTERSECT ALL SELECT 1, 2) UNION ALL SELECT 3, 4) ORDER BY x;

SELECT 'Tables';
CREATE TABLE t_union_unused (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_union_unused VALUES (1, 1), (2, 2), (3, 3);
SELECT sum(a), count() FROM ((SELECT a, b FROM t_union_unused EXCEPT ALL SELECT a, b + 1 FROM t_union_unused WHERE a = 2) UNION ALL SELECT a, b FROM t_union_unused WHERE a = 3);
SELECT sum(a), count() FROM ((SELECT a, b FROM t_union_unused EXCEPT ALL SELECT a, b FROM t_union_unused WHERE a = 2) UNION ALL SELECT a, b FROM t_union_unused WHERE a = 3);
DROP TABLE t_union_unused;

-- The unused column throws when it is calculated, so the query works only if the column is removed.
SELECT 'The unused column of a UNION ALL without INTERSECT and EXCEPT is still removed';
SELECT a FROM (SELECT 1 AS a, throwIf(number = 0) AS b FROM numbers(1) UNION ALL SELECT 3, 4) ORDER BY a;
