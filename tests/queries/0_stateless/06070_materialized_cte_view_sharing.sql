-- https://github.com/ClickHouse/ClickHouse/issues/113711
SET enable_parallel_replicas = 0;
SET output_format_decimal_trailing_zeros = 0;

CREATE TABLE test_cte (customer_id UInt32, amount Decimal(10, 2))
ENGINE = MergeTree ORDER BY customer_id;
INSERT INTO test_cte VALUES (1, 500.00), (1, 750.00), (2, 200.00), (2, 300.00), (3, 1500.00);

CREATE VIEW view_cte AS
WITH summary AS MATERIALIZED
(
    SELECT customer_id, sum(amount) AS total_amount FROM test_cte GROUP BY customer_id
)
SELECT * FROM summary AS s1 INNER JOIN summary AS s2 ON s1.customer_id = s2.customer_id
SETTINGS enable_materialized_cte = 1, final = 1;

SELECT
    countIf(explain LIKE '%MaterializingCTEs%'),
    countIf(explain LIKE '%MaterializingCTE (%'),
    countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN indexes = 1 SELECT * FROM view_cte);
SELECT * FROM view_cte ORDER BY customer_id FORMAT TSVWithNamesAndTypes;

DROP VIEW view_cte;
DROP TABLE test_cte;

SET enable_materialized_cte = 1;

-- A direct query already materializes `m` during resolution.
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u = b.u FROM m AS a CROSS JOIN m AS b;

-- Both readers of `b` must see the same row, including the value read directly from `a`.
CREATE VIEW v_chain AS
WITH
    a AS MATERIALIZED (SELECT generateUUIDv4() AS u),
    b AS MATERIALIZED (SELECT u, generateUUIDv4() AS v FROM a)
SELECT b1.u = b2.u AS same_u, b1.v = b2.v AS same_v, b1.u = a.u AS same_a
FROM b AS b1 CROSS JOIN b AS b2 CROSS JOIN a;

-- `EXPLAIN` prints the main input first, then the writer at each level, innermost first.
SELECT if(explain LIKE '%MaterializingCTEs%', 'level', extract(explain, 'Materializing CTE: (\\w+)'))
FROM (EXPLAIN SELECT * FROM v_chain)
WHERE explain LIKE '%MaterializingCTE%';
SELECT * FROM v_chain;
DROP VIEW v_chain;

-- Both uses of `m` come from the bodies of ordinary CTEs.
CREATE VIEW v_through_plain AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u), a AS (SELECT * FROM m), b AS (SELECT * FROM m)
SELECT a.u = b.u AS same FROM a CROSS JOIN b;
SELECT * FROM v_through_plain;
DROP VIEW v_through_plain;

-- The unrelated alias `m` must not affect the binding of `IN m`.
CREATE VIEW v_mixed AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u IN m AS same FROM m AS a WHERE 1 IN (SELECT 1 AS m);
SELECT * FROM v_mixed;
DROP VIEW v_mixed;

CREATE VIEW v_mixed_union AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u UNION ALL SELECT generateUUIDv4() AS u)
SELECT countIf(u IN m) AS hits FROM m;
SELECT * FROM v_mixed_union;
DROP VIEW v_mixed_union;

-- The runtime set's source plan must retain the writer owned by the stored view.
CREATE TABLE t_outer (x UInt64) ENGINE = Memory;
INSERT INTO t_outer SELECT number FROM numbers(5);
CREATE VIEW v_set AS
WITH m AS MATERIALIZED (SELECT number AS x, generateUUIDv4() AS u FROM numbers(3))
SELECT a.x AS x FROM m AS a INNER JOIN m AS b ON a.u = b.u;
SELECT count(), sum(x) FROM (SELECT x FROM t_outer) WHERE x IN (SELECT x FROM v_set)
SETTINGS analyzer_inline_views = 0, rewrite_in_to_join = 0, optimize_move_to_prewhere = 0;
DROP VIEW v_set;
DROP TABLE t_outer;
