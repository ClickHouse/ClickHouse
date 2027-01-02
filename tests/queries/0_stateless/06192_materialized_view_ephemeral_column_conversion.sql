-- Tags: no-replicated-database, no-random-detach
-- no-replicated-database: a refreshable view with a non-replicated target is refused on a Replicated database
-- no-random-detach: reattaching the refreshable view restarts its refresh schedule, so the number of refreshes the test waits for differs

-- A materialized view converts the EPHEMERAL columns of its target that it outputs to their declared types before
-- the defaults of the target read them, as an INSERT into the target does.

DROP TABLE IF EXISTS rmv_dst;
DROP TABLE IF EXISTS rmv_src;
DROP TABLE IF EXISTS mv_inner;
DROP TABLE IF EXISTS mv_type;
DROP TABLE IF EXISTS mv_default;
DROP TABLE IF EXISTS dst_type;
DROP TABLE IF EXISTS dst_default;
DROP TABLE IF EXISTS src;

CREATE TABLE src (a String) ENGINE = Memory;

CREATE TABLE dst_default (e Int32 EPHEMERAL, y Int32 DEFAULT e + 1) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_default TO dst_default AS SELECT a AS e FROM src;

CREATE TABLE dst_type (e Int32 EPHEMERAL, t String DEFAULT toTypeName(e), s String MATERIALIZED toString(e)) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_type TO dst_type AS SELECT a AS e FROM src;

CREATE MATERIALIZED VIEW mv_inner (e Int32 EPHEMERAL, y Int32 DEFAULT e + 1) ENGINE = MergeTree ORDER BY y AS SELECT a AS e FROM src;

INSERT INTO src VALUES ('042');

SELECT 'default', y FROM dst_default ORDER BY y;
SELECT 'type', t, s FROM dst_type ORDER BY ALL;
SELECT 'inner', y FROM mv_inner ORDER BY y;

-- The same value inserted into the target directly.
INSERT INTO dst_type (e) SELECT a FROM src;
SELECT 'type and direct insert', t, s FROM dst_type ORDER BY ALL;

-- A refreshable view appending into the source of the views above, and one writing the EPHEMERAL column itself.
CREATE MATERIALIZED VIEW rmv_src REFRESH EVERY 1 YEAR APPEND TO src EMPTY AS SELECT '7' AS a;
SYSTEM REFRESH VIEW rmv_src;
SYSTEM WAIT VIEW rmv_src;

CREATE MATERIALIZED VIEW rmv_dst REFRESH EVERY 1 YEAR APPEND TO dst_default EMPTY AS SELECT a AS e FROM src;
SYSTEM REFRESH VIEW rmv_dst;
SYSTEM WAIT VIEW rmv_dst;

SELECT 'default after refreshes', y FROM dst_default ORDER BY y;
SELECT 'type after refreshes', t, s FROM dst_type ORDER BY ALL;
SELECT 'inner after refreshes', y FROM mv_inner ORDER BY y;

DROP TABLE rmv_dst;
DROP TABLE rmv_src;
DROP TABLE mv_inner;
DROP TABLE mv_type;
DROP TABLE mv_default;
DROP TABLE dst_type;
DROP TABLE dst_default;
DROP TABLE src;
