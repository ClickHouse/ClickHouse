-- Tags: no-fasttest
-- no-fasttest: collations depend on ICU

-- A column that a JOIN replicated lazily is sorted with a collation by sorting its nested column and placing
-- next to each of its rows the rows that refer to it. The results must be the same as for full columns.

SET enable_lazy_columns_replication = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1;

DROP TABLE IF EXISTS t_left;
DROP TABLE IF EXISTS t_right;
DROP VIEW IF EXISTS v_runs;
DROP VIEW IF EXISTS v_scattered;

-- The order of a collation differs from the order of the bytes: lowercase and uppercase letters, and letters with diacritics.
CREATE TABLE t_left (k UInt64, s String, n Nullable(String)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_right (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_left SELECT
    number,
    ['a', 'A', 'b', 'B', 'ä', 'Ä', 'z', 'Z', 'é', 'e'][number % 10 + 1] || toString(number % 30),
    if(number % 4 = 0, NULL, ['x', 'X', 'ö', 'o', 'Y'][number % 5 + 1] || toString(number % 3))
FROM numbers(300);
INSERT INTO t_right SELECT number % 300, number FROM numbers(6000);

-- Every row of the left table is repeated 20 times in a row.
CREATE VIEW v_runs AS SELECT l.s AS s, l.n AS n, r.x AS x FROM t_left AS l INNER JOIN t_right AS r ON l.k = r.k;
-- The sorting keeps the columns replicated, and the rows that refer to one row of the left table are apart from each other.
-- (The limit is to keep the sorting where the order of the rows does not matter.)
CREATE VIEW v_scattered AS SELECT s, n, x FROM v_runs ORDER BY x LIMIT 1000000;

SELECT s FROM v_runs ORDER BY s COLLATE 'en' LIMIT 3;
SELECT s FROM v_scattered ORDER BY s DESC COLLATE 'en' LIMIT 3;
SELECT s FROM v_scattered ORDER BY s COLLATE 'en' LIMIT 3 OFFSET 2990;
SELECT n FROM v_scattered ORDER BY n NULLS FIRST COLLATE 'en' LIMIT 2 OFFSET 1499;
SELECT n FROM v_scattered ORDER BY n DESC COLLATE 'en' LIMIT 2 OFFSET 899;
SELECT s, x FROM v_scattered ORDER BY s COLLATE 'en', x DESC LIMIT 3;
SELECT x % 2, s, x FROM v_scattered ORDER BY x % 2, s DESC COLLATE 'en', x LIMIT 3;
SELECT n, s, x FROM v_scattered ORDER BY n DESC NULLS LAST COLLATE 'en', s COLLATE 'en', x LIMIT 3 OFFSET 4000;
SELECT count(), cityHash64(groupArray(s)) FROM (SELECT s FROM v_runs ORDER BY s COLLATE 'en');
SELECT count(), cityHash64(groupArray(s)) FROM (SELECT s FROM v_scattered ORDER BY s DESC COLLATE 'en');
SELECT count(), cityHash64(groupArray(n)) FROM (SELECT n FROM v_scattered ORDER BY n COLLATE 'en');
SELECT count(), cityHash64(groupArray((s, x))) FROM (SELECT s, x FROM v_scattered ORDER BY s COLLATE 'en', x);
-- The order by the bytes is different.
SELECT s FROM v_scattered ORDER BY s LIMIT 1 OFFSET 2990;

DROP VIEW v_runs;
DROP VIEW v_scattered;
DROP TABLE t_left;
DROP TABLE t_right;
