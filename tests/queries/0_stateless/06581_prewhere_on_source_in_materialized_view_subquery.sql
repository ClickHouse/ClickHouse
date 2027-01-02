-- Tags: no-ordinary-database, no-replicated-database
-- A refreshable materialized view needs an `Atomic` database, and a `Replicated` target in a `Replicated` database.

-- https://github.com/ClickHouse/ClickHouse/issues/148861
-- `PREWHERE` on the source table in a subquery of a materialized view filters the inserted rows.

SET async_insert = 0;

CREATE TABLE src (x UInt64, y UInt64, a UInt64 ALIAS y + 1) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst (name String, x UInt64) ENGINE = MergeTree ORDER BY (name, x);
INSERT INTO other VALUES (1), (2), (3), (4);
-- Inserted before the views are created, so no view may see this row.
INSERT INTO src VALUES (4, 1);

CREATE MATERIALIZED VIEW mv_in TO dst AS
    SELECT 'in' AS name, x FROM src WHERE x IN (SELECT x FROM src PREWHERE y > 0);
CREATE MATERIALIZED VIEW mv_join TO dst AS
    SELECT 'join' AS name, s.x AS x FROM src AS s INNER JOIN (SELECT x FROM src PREWHERE y > 0) AS t ON s.x = t.x;
CREATE MATERIALIZED VIEW mv_scalar TO dst AS
    SELECT 'scalar' AS name, (SELECT count() FROM src PREWHERE y > 0) AS x FROM src;
CREATE MATERIALIZED VIEW mv_alias_column TO dst AS
    WITH s AS (SELECT x FROM src PREWHERE a > 1) SELECT 'alias column in CTE' AS name, x FROM src WHERE x IN (SELECT x FROM s);
CREATE MATERIALIZED VIEW mv_constant TO dst AS
    SELECT 'constant' AS name, x FROM src WHERE x IN (SELECT x FROM src PREWHERE 1);
-- The condition is applied before the join: a row that it removes leaves the left row without a match.
CREATE MATERIALIZED VIEW mv_outer_join TO dst AS
    SELECT 'outer join' AS name, t.x * 10 + t.sx AS x FROM src AS b
    INNER JOIN (SELECT o.x AS x, s.x AS sx FROM other AS o LEFT JOIN src AS s ON o.x = s.x PREWHERE s.y > 0) AS t ON b.x = t.x;

INSERT INTO src VALUES (1, 1), (2, 0), (3, 7);
SELECT name, groupArray(x) FROM (SELECT * FROM dst ORDER BY ALL) GROUP BY name ORDER BY name;

SELECT 'row policy on a column that only PREWHERE reads';
TRUNCATE TABLE dst;
CREATE ROW POLICY p ON src USING y < 5 TO ALL;
INSERT INTO src VALUES (1, 1), (2, 0), (3, 7);
SELECT name, groupArray(x) FROM (SELECT * FROM dst ORDER BY ALL) GROUP BY name ORDER BY name;
DROP ROW POLICY p ON src;

SELECT 'refreshable view that inserts into the source';
TRUNCATE TABLE dst;
CREATE MATERIALIZED VIEW rmv_to_src REFRESH AFTER 1 YEAR APPEND TO src AS SELECT toUInt64(number + 1) AS x, number AS y FROM numbers(3);
SYSTEM WAIT VIEW rmv_to_src;
SELECT name, groupArray(x) FROM (SELECT * FROM dst ORDER BY ALL) GROUP BY name ORDER BY name;

SELECT 'refreshable view that reads the source';
CREATE TABLE dst_refresh (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW rmv_from_src REFRESH AFTER 1 YEAR APPEND TO dst_refresh AS SELECT DISTINCT x FROM src WHERE x IN (SELECT x FROM src PREWHERE y > 0);
SYSTEM WAIT VIEW rmv_from_src;
SELECT groupArray(x) FROM (SELECT x FROM dst_refresh ORDER BY x);

SELECT 'INSERT RETURNING';
INSERT INTO other RETURNING (SELECT x FROM other PREWHERE x = 6) SELECT arrayJoin([5, 6]);

DROP TABLE rmv_from_src, rmv_to_src;
DROP TABLE mv_in, mv_join, mv_scalar, mv_alias_column, mv_constant, mv_outer_join;
DROP TABLE src, other, dst, dst_refresh;
