-- An unaliased EXISTS is folded into a constant when a query runs, but not when a definition is stored.
-- Its column must have the same name in both cases: a materialized view matches columns by name and
-- fills a column that it does not find with the default value.

SET execute_exists_as_scalar_subquery = 1;

DROP TABLE IF EXISTS rmv_to_src;
DROP TABLE IF EXISTS rmv_from_src;
DROP TABLE IF EXISTS mv_own;
DROP TABLE IF EXISTS mv_chained;
DROP TABLE IF EXISTS mv_to;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS t2;

CREATE TABLE t2 (a Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t2 VALUES (1), (100);

SELECT EXISTS (SELECT a FROM t2), EXISTS (SELECT a FROM t2 WHERE a = 5) FORMAT TSVWithNames SETTINGS execute_exists_as_scalar_subquery = 1;
SELECT EXISTS (SELECT a FROM t2), EXISTS (SELECT a FROM t2 WHERE a = 5) FORMAT TSVWithNames SETTINGS execute_exists_as_scalar_subquery = 0;

CREATE TABLE src (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
CREATE TABLE dst (a Int32, `in(1, _subquery_1)` UInt8 DEFAULT 77) ENGINE = MergeTree ORDER BY a;

CREATE MATERIALIZED VIEW mv_to TO dst AS SELECT a, EXISTS (SELECT a FROM t2) FROM src;
CREATE MATERIALIZED VIEW mv_chained ENGINE = MergeTree ORDER BY a AS SELECT a, `in(1, _subquery_1)` AS e FROM dst;
CREATE MATERIALIZED VIEW mv_own ENGINE = MergeTree ORDER BY a AS
    SELECT a, NOT EXISTS (SELECT a FROM t2 WHERE a = 5), if(EXISTS (SELECT a FROM t2), a, b) FROM src;

INSERT INTO src VALUES (1, 2);

SELECT 'mv_to', * FROM dst ORDER BY a;
SELECT 'mv_chained', * FROM mv_chained ORDER BY a;
SELECT 'mv_own', * FROM mv_own ORDER BY a;

-- A refreshable view that inserts into the source of the views above.
CREATE MATERIALIZED VIEW rmv_to_src REFRESH AFTER 1 YEAR SETTINGS all_replicas = 1 APPEND TO src EMPTY AS
    SELECT 3::Int32 AS a, 4::Int32 AS b;
SYSTEM REFRESH VIEW rmv_to_src;
SYSTEM WAIT VIEW rmv_to_src;

SELECT 'mv_to after refresh', * FROM dst ORDER BY a;
SELECT 'mv_chained after refresh', * FROM mv_chained ORDER BY a;
SELECT 'mv_own after refresh', * FROM mv_own ORDER BY a;

-- A refreshable view with an unaliased EXISTS.
CREATE MATERIALIZED VIEW rmv_from_src REFRESH AFTER 1 YEAR SETTINGS all_replicas = 1 APPEND ENGINE = MergeTree ORDER BY a EMPTY AS
    SELECT a, EXISTS (SELECT a FROM t2) FROM src;
SYSTEM REFRESH VIEW rmv_from_src;
SYSTEM WAIT VIEW rmv_from_src;

SELECT 'rmv_from_src', * FROM rmv_from_src ORDER BY a;

DROP TABLE rmv_to_src;
DROP TABLE rmv_from_src;
DROP TABLE mv_own;
DROP TABLE mv_chained;
DROP TABLE mv_to;
DROP TABLE dst;
DROP TABLE src;
DROP TABLE t2;
