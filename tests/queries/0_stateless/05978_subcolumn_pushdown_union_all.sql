-- A UNION ALL arm that needs the whole column must extract after its type conversion or DISTINCT.

SET enable_analyzer = 1;
SET optimize_push_subcolumns_into_subqueries = 1;

DROP VIEW IF EXISTS v_union_subcolumns;
DROP TABLE IF EXISTS t_dynamic;
DROP TABLE IF EXISTS t_typed;
CREATE TABLE t_dynamic (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_typed (d JSON(label String)) ENGINE = Memory;
INSERT INTO t_dynamic VALUES (1, '{"label":"x","other":1}'), (1, '{"label":"x","other":2}'), (2, '{"label":3}');
INSERT INTO t_typed VALUES ('{"label":"x"}');

SELECT 'mixed arms';
SELECT count()
FROM (SELECT j AS p FROM t_dynamic UNION ALL SELECT d AS other FROM t_typed UNION ALL SELECT DISTINCT j FROM t_dynamic WHERE id = 1)
WHERE p.label.:String = 'x';
SELECT count()
FROM (SELECT j AS p FROM t_dynamic UNION ALL SELECT d AS other FROM t_typed UNION ALL SELECT DISTINCT j FROM t_dynamic WHERE id = 1)
WHERE p.label.:String = 'x'
SETTINGS optimize_push_subcolumns_into_subqueries = 0;

SELECT 'typed arm reads the whole column';
SELECT countIf(explain LIKE '%column_name: j.label.:`String`,%'), countIf(explain LIKE '%column_name: d,%')
FROM
(
    EXPLAIN QUERY TREE
    SELECT p.label.:String FROM (SELECT j AS p FROM t_dynamic UNION ALL SELECT d AS other FROM t_typed)
);

SELECT 'distinct union compares the whole column';
SELECT count()
FROM (SELECT j AS p FROM t_dynamic WHERE id = 1 UNION DISTINCT SELECT j FROM t_dynamic WHERE id = 1)
WHERE p.label.:String = 'x';

SELECT 'subquery depth limit';
SELECT countIf(explain LIKE '%column_name: j.label.:`String`,%'), countIf(explain LIKE '%column_name: j,%') > 0
FROM
(
    EXPLAIN QUERY TREE
    SELECT p.label.:String FROM (SELECT j AS p FROM t_dynamic UNION ALL SELECT j FROM t_dynamic)
    SETTINGS max_subquery_depth = 1
);

SELECT 'stored view';
CREATE VIEW v_union_subcolumns AS SELECT j AS p FROM t_dynamic UNION ALL SELECT d FROM t_typed;
SELECT count() FROM v_union_subcolumns WHERE p.label.:String = 'x';
SELECT count() FROM v_union_subcolumns WHERE p.label.:String = 'x'
SETTINGS optimize_push_subcolumns_into_subqueries = 0;
DROP VIEW v_union_subcolumns;

DROP TABLE t_dynamic;
DROP TABLE t_typed;
