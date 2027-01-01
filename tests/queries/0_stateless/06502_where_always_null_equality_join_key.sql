-- Random settings limits: query_plan_merge_filter_into_join_condition=(1, None)
-- A `WHERE` equality of type `Nullable(Nothing)` can only be NULL, so it stays a filter instead of becoming a JOIN key.

SET enable_parallel_replicas = 0;
SET query_plan_join_swap_table = 'false';
SET enable_join_runtime_filters = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;

DROP VIEW IF EXISTS v;
DROP TABLE IF EXISTS t;

CREATE TABLE t (id UInt64, parent UInt64, other UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 1, 10), (2, 1, 20);

-- `other` is a separate column, because `parent` inside the view means the alias, not the column of `t`.
CREATE VIEW v AS SELECT id, NULL AS parent, CAST(NULL AS Nullable(UInt64)) AS typed_parent, other FROM t;

SELECT 'The equality is the whole WHERE';
SELECT count() FROM v INNER JOIN t ON v.id = t.id WHERE v.parent = t.parent;
SELECT count() FROM t INNER JOIN v ON v.id = t.id WHERE v.parent = t.parent;
SELECT count() FROM v INNER JOIN t USING (id) WHERE v.parent = t.parent;
SELECT count() FROM v AS a INNER JOIN v AS b ON a.id = b.id WHERE a.parent = b.parent;
SELECT count() FROM v, t WHERE v.parent = t.parent SETTINGS cross_to_inner_join_rewrite = 0;

SELECT 'The SELECT list uses the equality';
SELECT v.id, v.parent = t.parent AS e FROM v INNER JOIN t ON v.id = t.id WHERE v.parent = t.parent AND t.id > 0;
SELECT v.id, v.parent = t.parent AS e FROM v INNER JOIN t ON v.id = t.id WHERE v.parent = t.parent AND v.other = t.other;

SELECT 'Other equalities still become JOIN keys';
SELECT v.id FROM v INNER JOIN t ON v.id = t.id WHERE v.other = t.other ORDER BY v.id;

SELECT extract(explain, '(?:Filter column|Join conditions): .*') AS line FROM
(
    EXPLAIN
    SELECT v.id FROM v INNER JOIN t ON v.id = t.id WHERE v.parent = t.parent AND v.other = t.other
) WHERE line != '';

SELECT extract(explain, '(?:Filter column|Join conditions): .*') AS line FROM
(
    EXPLAIN
    SELECT v.id FROM v INNER JOIN t ON v.id = t.id WHERE v.typed_parent = t.parent
) WHERE line != '';

DROP VIEW v;
DROP TABLE t;
