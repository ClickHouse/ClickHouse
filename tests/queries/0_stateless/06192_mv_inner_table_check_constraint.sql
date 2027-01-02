-- Tags: memory-engine, log-engine, no-random-detach
-- Tag no-random-detach: reattaching a refreshable materialized view restarts its background refresh, so `SYSTEM WAIT VIEW`
-- may wait for a refresh that has not run yet and not see the expected failure.

-- The CHECK constraint of a materialized view without TO is enforced for every inner engine, not only MergeTree.
-- INDEX and PROJECTION are rejected where they would be ignored: for an inner engine without them, and with TO.

CREATE TABLE src_memory (x Int32) ENGINE = Null;
CREATE TABLE src_log (x Int32) ENGINE = Null;
CREATE TABLE src_tinylog (x Int32) ENGINE = Null;
CREATE TABLE src_stripelog (x Int32) ENGINE = Null;

CREATE MATERIALIZED VIEW mv_memory (x Int32, CONSTRAINT c CHECK x > 0) ENGINE = Memory AS SELECT x FROM src_memory;
CREATE MATERIALIZED VIEW mv_log (x Int32, CONSTRAINT c CHECK x > 0) ENGINE = Log AS SELECT x FROM src_log;
CREATE MATERIALIZED VIEW mv_tinylog (x Int32, CONSTRAINT c CHECK x > 0) ENGINE = TinyLog AS SELECT x FROM src_tinylog;
CREATE MATERIALIZED VIEW mv_stripelog (x Int32, CONSTRAINT c CHECK x > 0) ENGINE = StripeLog AS SELECT x FROM src_stripelog;

INSERT INTO src_memory VALUES (-1); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO src_log VALUES (-1); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO src_tinylog VALUES (-1); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO src_stripelog VALUES (-1); -- { serverError VIOLATED_CONSTRAINT }

INSERT INTO mv_memory VALUES (-2); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO mv_log VALUES (-2); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO mv_tinylog VALUES (-2); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO mv_stripelog VALUES (-2); -- { serverError VIOLATED_CONSTRAINT }

INSERT INTO src_memory VALUES (1);
INSERT INTO src_log VALUES (1);
INSERT INTO src_tinylog VALUES (1);
INSERT INTO src_stripelog VALUES (1);

-- R1: a refreshable view that appends into the source of an ordinary view.
CREATE MATERIALIZED VIEW rmv_append REFRESH EVERY 1 YEAR SETTINGS all_replicas = 1, refresh_retries = 0
    APPEND TO src_memory EMPTY AS SELECT toInt32(-3) AS x;
SYSTEM REFRESH VIEW rmv_append;
SYSTEM WAIT VIEW rmv_append; -- { serverError REFRESH_FAILED }
SELECT 'rmv_append', exception LIKE '%VIOLATED_CONSTRAINT%' FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rmv_append';

-- R2: a refreshable view that appends into its own inner table.
CREATE TABLE rmv_data (x Int32) ENGINE = Memory;
INSERT INTO rmv_data VALUES (-4);
CREATE MATERIALIZED VIEW rmv_inner REFRESH EVERY 1 YEAR SETTINGS all_replicas = 1, refresh_retries = 0
    APPEND (x Int32, CONSTRAINT c CHECK x > 0) ENGINE = Memory EMPTY AS SELECT x FROM rmv_data;
SYSTEM REFRESH VIEW rmv_inner;
SYSTEM WAIT VIEW rmv_inner; -- { serverError REFRESH_FAILED }
SELECT 'rmv_inner', exception LIKE '%VIOLATED_CONSTRAINT%' FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rmv_inner';
TRUNCATE TABLE rmv_data;
INSERT INTO rmv_data VALUES (4);
SYSTEM REFRESH VIEW rmv_inner;
SYSTEM WAIT VIEW rmv_inner;

SELECT 'memory', * FROM mv_memory;
SELECT 'log', * FROM mv_log;
SELECT 'tinylog', * FROM mv_tinylog;
SELECT 'stripelog', * FROM mv_stripelog;
SELECT 'rmv_inner', * FROM rmv_inner;

-- An inner engine without skipping indices or projections rejects them, as a plain table of that engine does.
CREATE MATERIALIZED VIEW mv_memory_index (x Int32, INDEX i x TYPE minmax) ENGINE = Memory AS SELECT x FROM src_memory; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_log_projection (x Int32, PROJECTION p (SELECT x ORDER BY x)) ENGINE = Log AS SELECT x FROM src_log; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW rmv_memory_index REFRESH EVERY 1 YEAR SETTINGS all_replicas = 1
    APPEND (x Int32, INDEX i x TYPE minmax) ENGINE = Memory EMPTY AS SELECT x FROM rmv_data; -- { serverError BAD_ARGUMENTS }

-- With TO, the constraints, indices and projections belong to the TO table.
CREATE TABLE src_to (x Int32) ENGINE = Null;
CREATE TABLE dst (x Int32) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_to_constraint TO dst (x Int32, CONSTRAINT c CHECK x > 0) AS SELECT x FROM src_to; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_to_index TO dst (x Int32, INDEX i x TYPE minmax) AS SELECT x FROM src_to; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_to_projection TO dst (x Int32, PROJECTION p (SELECT x ORDER BY x)) AS SELECT x FROM src_to; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW rmv_to_constraint REFRESH EVERY 1 YEAR TO dst (x Int32, CONSTRAINT c CHECK x > 0) AS SELECT x FROM src_to; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW mv_to TO dst (x Int32) AS SELECT x FROM src_to;
INSERT INTO src_to VALUES (-5);
SELECT 'dst', * FROM dst;
