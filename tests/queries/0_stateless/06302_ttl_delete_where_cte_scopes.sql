-- The column list makes `a` the first column, even though the body names its second column `a`.
CREATE TABLE ttl_alias (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v IN (
        WITH t(a, b) AS (SELECT toUInt64(100) AS b, toUInt64(101) AS a)
        SELECT a FROM t);

INSERT INTO ttl_alias SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
OPTIMIZE TABLE ttl_alias FINAL;
SELECT v FROM ttl_alias ORDER BY v;

-- The in-memory predicate must agree with the one parsed from metadata.
TRUNCATE TABLE ttl_alias;
DETACH TABLE ttl_alias PERMANENTLY SYNC;
ATTACH TABLE ttl_alias;
INSERT INTO ttl_alias SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
OPTIMIZE TABLE ttl_alias FINAL;
SELECT v FROM ttl_alias ORDER BY v;
DROP TABLE ttl_alias;

-- A materialized CTE requires a query context. Validation in the global context must reject it
-- instead of silently turning two references into independent subqueries.
CREATE TABLE ttl_materialized (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v IN (
        WITH t AS MATERIALIZED (SELECT rand64() AS r)
        SELECT toUInt64(100) FROM t AS a, t AS b WHERE a.r = b.r
        SETTINGS enable_materialized_cte = 1); -- { serverError THERE_IS_NO_QUERY }

-- Both `FROM` clauses read the table. One is inside the CTE's own body and the other
-- cannot see the enclosing declaration. The right side of `IN` reads the CTE.
CREATE TABLE ttl_src (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO ttl_src VALUES (100);
CREATE TABLE ttl_scope (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d WHERE v IN (
        WITH ttl_src AS (SELECT v + 1 AS v FROM ttl_src)
        SELECT v + 1 FROM (SELECT v FROM ttl_src SETTINGS enable_global_with_statement = 0)
        WHERE v + 1 IN ttl_src);

INSERT INTO ttl_scope SELECT now() - INTERVAL 1 HOUR, number + 100 FROM numbers(2);
OPTIMIZE TABLE ttl_scope FINAL;
SELECT v FROM ttl_scope ORDER BY v;
DROP TABLE ttl_scope;
DROP TABLE ttl_src;
