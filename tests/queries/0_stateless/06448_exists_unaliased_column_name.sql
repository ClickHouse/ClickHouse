-- The analyzer generates the names of expressions with a subquery and without an alias, and an INSERT, which executes the
-- subqueries, can generate other names than CREATE. A materialized view matches columns by name, so it must use the names
-- of its definition: otherwise a column gets its default value, or the value of another column.

DROP TABLE IF EXISTS mv_dropped_extra;
DROP TABLE IF EXISTS mv_dropped_star;
DROP TABLE IF EXISTS mv_dropped_qualified;
DROP TABLE IF EXISTS mv_dropped_named;
DROP TABLE IF EXISTS mv_dropped_ephemeral;
DROP TABLE IF EXISTS mv_dropped;
DROP TABLE IF EXISTS dropped;
DROP TABLE IF EXISTS src_dropped;
DROP TABLE IF EXISTS rmv_to_src;
DROP TABLE IF EXISTS rmv_from_src;
DROP TABLE IF EXISTS mv_ephemeral;
DROP TABLE IF EXISTS mv_by_value;
DROP TABLE IF EXISTS mv_cte;
DROP TABLE IF EXISTS mv_union;
DROP TABLE IF EXISTS mv_folded;
DROP TABLE IF EXISTS mv_aliased;
DROP TABLE IF EXISTS mv_nested;
DROP TABLE IF EXISTS mv_scalar;
DROP TABLE IF EXISTS mv_literal;
DROP TABLE IF EXISTS mv_shifted;
DROP TABLE IF EXISTS mv_own;
DROP TABLE IF EXISTS mv_chained;
DROP TABLE IF EXISTS mv_to;
DROP TABLE IF EXISTS dst_by_value;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS t2;

CREATE TABLE t2 (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t2 VALUES (1), (100);

CREATE TABLE src (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
CREATE TABLE dst (a Int32, `in(1, _subquery_1)` UInt8 DEFAULT 77, `in(1, _subquery_3)` UInt8 DEFAULT 77) ENGINE = MergeTree ORDER BY a;

CREATE MATERIALIZED VIEW mv_to TO dst AS SELECT a, EXISTS (SELECT a FROM t2), EXISTS (SELECT a FROM t2 WHERE a = 5) FROM src;
CREATE MATERIALIZED VIEW mv_chained ENGINE = MergeTree ORDER BY a AS SELECT a, `in(1, _subquery_1)` AS e FROM dst;
CREATE MATERIALIZED VIEW mv_own ENGINE = MergeTree ORDER BY a AS
    SELECT a, NOT EXISTS (SELECT a FROM t2 WHERE a = 5), if(EXISTS (SELECT a FROM t2), a, b) FROM src;

-- The branch that is not taken shifts the numbers in the generated names, but only when `EXISTS` is folded into a constant.
CREATE MATERIALIZED VIEW mv_shifted ENGINE = MergeTree ORDER BY a AS
    SELECT
        a,
        if(EXISTS (SELECT 1), 6, (SELECT 5)) AS x,
        if(EXISTS (SELECT 2), 7, (SELECT 4)) AS y,
        EXISTS (SELECT 1),
        EXISTS (SELECT 1 WHERE 0)
    FROM src;

-- The folded `EXISTS` is named by its value, like the literal.
CREATE MATERIALIZED VIEW mv_literal ENGINE = MergeTree ORDER BY a AS
    SELECT a, 1, EXISTS (SELECT a FROM t2), 0, EXISTS (SELECT a FROM t2 WHERE a = 5) FROM src;

CREATE MATERIALIZED VIEW mv_scalar ENGINE = MergeTree ORDER BY a AS
    SELECT a, if((SELECT count() > 0 FROM t2), (SELECT max(a) FROM t2), 0), (SELECT min(a) FROM t2) FROM src;

CREATE MATERIALIZED VIEW mv_nested ENGINE = MergeTree ORDER BY a AS
    SELECT * FROM (SELECT a, if(EXISTS (SELECT a FROM t2), 6, (SELECT 5)), EXISTS (SELECT a FROM t2) FROM src);

-- The names contain only aliases. Executing `many` fails, so the INSERT sees only the branch that is taken, with its name.
CREATE MATERIALIZED VIEW mv_aliased ENGINE = MergeTree ORDER BY a AS
    WITH (SELECT count() > 0 FROM t2) AS cond, (SELECT a FROM t2) AS many
    SELECT a, if(cond, 6, many), CASE WHEN cond THEN b ELSE many END, EXISTS (SELECT a FROM t2) FROM src;

-- CREATE does not execute the subqueries, so for it `intDiv` divides by zero, and the definition has the names `a` and `b`.
CREATE MATERIALIZED VIEW mv_folded ENGINE = MergeTree ORDER BY a AS
    SELECT * FROM
    (
        SELECT
            if(1, a, intDiv(1, (SELECT min(a) FROM t2))),
            CASE WHEN 1 THEN b ELSE intDiv(1, (SELECT min(a) FROM t2)) END,
            EXISTS (SELECT a FROM t2)
        FROM src
    );

CREATE MATERIALIZED VIEW mv_union ENGINE = MergeTree ORDER BY a AS
    SELECT * FROM
    (
        WITH (SELECT count() > 0 FROM t2) AS cond, (SELECT a FROM t2) AS many SELECT a, if(cond, 6, many) FROM src
        UNION ALL
        SELECT a + 10, 7 FROM src
    );

-- With one reference, the CTE is inlined.
SET enable_materialized_cte = 1;
CREATE MATERIALIZED VIEW mv_cte ENGINE = MergeTree ORDER BY a AS
    WITH
        (SELECT count() > 0 FROM t2) AS cond,
        (SELECT a FROM t2) AS many,
        cte AS MATERIALIZED (SELECT a, if(cond, 6, many) FROM src)
    SELECT * FROM cte WHERE a IN (SELECT a FROM cte);

-- The view can write only the name that the folded `EXISTS` gets.
CREATE TABLE dst_by_value (a Int32, `1` UInt8 DEFAULT 77, `in(1, _subquery_1)` UInt8 MATERIALIZED 5) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW mv_by_value TO dst_by_value AS SELECT a, EXISTS (SELECT a FROM t2) FROM src
    SETTINGS allow_materialized_view_with_bad_select = 1;

-- The value is used only by the `DEFAULT` of another column.
CREATE MATERIALIZED VIEW mv_ephemeral
    (a Int32, `in(1, _subquery_1)` UInt8 EPHEMERAL, e UInt8 DEFAULT `in(1, _subquery_1)`) ENGINE = MergeTree ORDER BY a AS
    SELECT a, EXISTS (SELECT a FROM t2) FROM src;

INSERT INTO src SETTINGS execute_exists_as_scalar_subquery = 1 VALUES (1, 2);
INSERT INTO src SETTINGS execute_exists_as_scalar_subquery = 0 VALUES (2, 3);

SELECT 'mv_to', * FROM dst ORDER BY a;
SELECT 'mv_chained', * FROM mv_chained ORDER BY a;
SELECT 'mv_own', * FROM mv_own ORDER BY a;
SELECT 'mv_shifted', * FROM mv_shifted ORDER BY a;
SELECT 'mv_literal', * FROM mv_literal ORDER BY a;
SELECT 'mv_scalar', * FROM mv_scalar ORDER BY a;
SELECT 'mv_nested', * FROM mv_nested ORDER BY a;
SELECT 'mv_aliased', * FROM mv_aliased ORDER BY a;
SELECT 'mv_folded', * FROM mv_folded ORDER BY a;
SELECT 'mv_union', * FROM mv_union ORDER BY a;
SELECT 'mv_cte', * FROM mv_cte ORDER BY a;
SELECT 'mv_by_value', *, `in(1, _subquery_1)` FROM dst_by_value ORDER BY a;
SELECT 'mv_ephemeral', * FROM mv_ephemeral ORDER BY a;

SET execute_exists_as_scalar_subquery = 1;

-- A refreshable view that inserts into the source of the views above.
CREATE MATERIALIZED VIEW rmv_to_src REFRESH AFTER 1 YEAR SETTINGS all_replicas = 1 APPEND TO src EMPTY AS
    SELECT 3::Int32 AS a, 4::Int32 AS b;
SYSTEM REFRESH VIEW rmv_to_src;
SYSTEM WAIT VIEW rmv_to_src;

SELECT 'mv_to after refresh', * FROM dst WHERE a = 3;
SELECT 'mv_chained after refresh', * FROM mv_chained WHERE a = 3;
SELECT 'mv_own after refresh', * FROM mv_own WHERE a = 3;
SELECT 'mv_shifted after refresh', * FROM mv_shifted WHERE a = 3;

-- A refreshable view with an unaliased EXISTS.
CREATE MATERIALIZED VIEW rmv_from_src REFRESH AFTER 1 YEAR SETTINGS all_replicas = 1 APPEND ENGINE = MergeTree ORDER BY a EMPTY AS
    SELECT a, if(EXISTS (SELECT a FROM t2), 6, (SELECT 5)), EXISTS (SELECT a FROM t2) FROM src;
SYSTEM REFRESH VIEW rmv_from_src;
SYSTEM WAIT VIEW rmv_from_src;

SELECT 'rmv_from_src', * FROM rmv_from_src ORDER BY a;

-- A table that only the branch that is not taken reads can be dropped.
CREATE TABLE src_dropped (a Int32) ENGINE = MergeTree ORDER BY a;
CREATE TABLE dropped (a Int32) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW mv_dropped (a Int32, x UInt8, `_subquery_1` UInt8, y UInt8, z UInt8 DEFAULT 9) ENGINE = MergeTree ORDER BY a AS
    SELECT a, (SELECT 5), if(EXISTS (SELECT 1), 6, (SELECT a FROM dropped)) AS x FROM src_dropped;
-- The query does not give the column `f(a)`, which is named like an expression.
CREATE MATERIALIZED VIEW mv_dropped_ephemeral (a Int32 EPHEMERAL, `f(a)` UInt8 EPHEMERAL, x UInt8, `_subquery_1` UInt8, y Int32 DEFAULT a + 1) ENGINE = MergeTree ORDER BY x AS
    SELECT a, (SELECT 5), if(EXISTS (SELECT 1), 6, (SELECT a FROM dropped)) AS x FROM src_dropped;
CREATE MATERIALIZED VIEW mv_dropped_named (a Int32, x UInt8, `f(a)` UInt8 DEFAULT 9) ENGINE = MergeTree ORDER BY a AS
    SELECT a, if(EXISTS (SELECT 1), 6, (SELECT a FROM dropped)) AS x FROM src_dropped;
CREATE MATERIALIZED VIEW mv_dropped_qualified (a Int32, x UInt8, `f(a)` UInt8 DEFAULT 9) ENGINE = MergeTree ORDER BY a AS
    SELECT s.a, if(EXISTS (SELECT 1), 6, (SELECT a FROM dropped)) AS x FROM src_dropped AS s;
CREATE MATERIALIZED VIEW mv_dropped_star (a Int32, `plus(a, 1)` Int64, x UInt8, `f(a)` UInt8 DEFAULT 9) ENGINE = MergeTree ORDER BY a AS
    SELECT *, a + 1, if(EXISTS (SELECT 1), 6, (SELECT a FROM dropped)) AS x FROM src_dropped;
-- The view does not have the column `extra`, but all its columns get a value.
CREATE MATERIALIZED VIEW mv_dropped_extra (a Int32, x UInt8) ENGINE = MergeTree ORDER BY a AS
    SELECT *, a AS extra, if(EXISTS (SELECT 1), 6, (SELECT a FROM dropped)) AS x FROM src_dropped
    SETTINGS allow_materialized_view_with_bad_select = 1;
DROP TABLE dropped;
INSERT INTO src_dropped VALUES (1);
SELECT 'mv_dropped', * FROM mv_dropped;
SELECT 'mv_dropped_ephemeral', * FROM mv_dropped_ephemeral;
SELECT 'mv_dropped_named', * FROM mv_dropped_named;
SELECT 'mv_dropped_qualified', * FROM mv_dropped_qualified;
SELECT 'mv_dropped_star', * FROM mv_dropped_star;
SELECT 'mv_dropped_extra', * FROM mv_dropped_extra;

DROP TABLE mv_dropped_extra;
DROP TABLE mv_dropped_star;
DROP TABLE mv_dropped_qualified;
DROP TABLE mv_dropped_named;
DROP TABLE mv_dropped_ephemeral;
DROP TABLE mv_dropped;
DROP TABLE src_dropped;
DROP TABLE rmv_to_src;
DROP TABLE rmv_from_src;
DROP TABLE mv_ephemeral;
DROP TABLE mv_by_value;
DROP TABLE mv_cte;
DROP TABLE mv_union;
DROP TABLE mv_folded;
DROP TABLE mv_aliased;
DROP TABLE mv_nested;
DROP TABLE mv_scalar;
DROP TABLE mv_literal;
DROP TABLE mv_shifted;
DROP TABLE mv_own;
DROP TABLE mv_chained;
DROP TABLE mv_to;
DROP TABLE dst_by_value;
DROP TABLE dst;
DROP TABLE src;
DROP TABLE t2;
