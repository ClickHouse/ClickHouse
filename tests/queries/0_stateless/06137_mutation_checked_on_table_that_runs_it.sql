-- Tags: no-random-detach
-- no-random-detach: a refresh of the refreshable materialized view fails while its inner table is reattached

-- Tests that a mutation addressed to a materialized view or an Alias table is checked against the
-- table that runs it, as the same mutation run directly on that table.

DROP TABLE IF EXISTS mv_col_alias;
DROP TABLE IF EXISTS mv_col;
DROP TABLE IF EXISTS mv_tbl;
DROP TABLE IF EXISTS rmv;
DROP TABLE IF EXISTS mv_none;
DROP TABLE IF EXISTS mv_to;
DROP TABLE IF EXISTS to_target;
DROP TABLE IF EXISTS mv_key;
DROP TABLE IF EXISTS key_alias;
DROP TABLE IF EXISTS key_target;
DROP TABLE IF EXISTS del_alias;
DROP TABLE IF EXISTS del_target;
DROP TABLE IF EXISTS src;

CREATE TABLE src (d Date, v UInt64) ENGINE = MergeTree ORDER BY tuple();

-- Case 1: a TTL on the view's own column, with no ALTER on the view since it was created.
CREATE MATERIALIZED VIEW mv_col (d Date, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY tuple() AS SELECT d, v FROM src;
ALTER TABLE mv_col MATERIALIZE TTL SETTINGS mutations_sync = 2;

-- Case 2: the same view after it is loaded again.
DETACH TABLE mv_col;
ATTACH TABLE mv_col;
ALTER TABLE mv_col MATERIALIZE TTL SETTINGS mutations_sync = 2;

-- Case 3: a table TTL of the inner table's engine.
CREATE MATERIALIZED VIEW mv_tbl ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 DAY AS SELECT d, v FROM src;
ALTER TABLE mv_tbl MATERIALIZE TTL SETTINGS mutations_sync = 2;

-- Case 4: a refreshable view, after a refresh and after it is loaded again.
CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR APPEND (d Date, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT d, v FROM src;
SYSTEM REFRESH VIEW rmv;
SYSTEM WAIT VIEW rmv;
ALTER TABLE rmv MATERIALIZE TTL SETTINGS mutations_sync = 2;
DETACH TABLE rmv;
ATTACH TABLE rmv;
ALTER TABLE rmv MATERIALIZE TTL SETTINGS mutations_sync = 2;

-- Case 5: no TTL anywhere, still refused.
CREATE MATERIALIZED VIEW mv_none ENGINE = MergeTree ORDER BY tuple() AS SELECT d, v FROM src;
ALTER TABLE mv_none MATERIALIZE TTL; -- { serverError INCORRECT_QUERY }

-- Case 6: a TO view, whose target has a TTL, still asks to run the statement on the target.
CREATE TABLE to_target (d Date, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv_to TO to_target AS SELECT d, v FROM src;
ALTER TABLE mv_to MATERIALIZE TTL; -- { serverError INCORRECT_QUERY }

-- Case 7: an UPDATE of a sorting key column of the inner table is refused upfront.
CREATE MATERIALIZED VIEW mv_key ENGINE = MergeTree ORDER BY k AS SELECT v AS k, d FROM src;
ALTER TABLE mv_key UPDATE k = 1 WHERE 1 SETTINGS alter_update_mode = 'heavy'; -- { serverError CANNOT_UPDATE_COLUMN }

-- Case 8: an Alias of the view of cases 1 and 2.
CREATE TABLE mv_col_alias ENGINE = Alias(mv_col);
ALTER TABLE mv_col_alias MATERIALIZE TTL SETTINGS mutations_sync = 2;

-- Case 9: an UPDATE of a sorting key column of an Alias table's target is refused upfront.
CREATE TABLE key_target (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE key_alias ENGINE = Alias(key_target);
ALTER TABLE key_alias UPDATE k = 1 WHERE 1 SETTINGS alter_update_mode = 'heavy'; -- { serverError CANNOT_UPDATE_COLUMN }

-- Case 10: a lightweight DELETE through an Alias table still runs.
CREATE TABLE del_target (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE del_alias ENGINE = Alias(del_target);
INSERT INTO del_target VALUES (0, 0), (1, 1);
DELETE FROM del_alias WHERE k = 0;
SELECT count() FROM del_alias;

-- The MATERIALIZE TTL mutations of cases 1-4 and 8, all completed.
SELECT count(), min(is_done)
FROM system.mutations
WHERE database = currentDatabase() AND command LIKE '%MATERIALIZE TTL%';

DROP TABLE mv_col_alias;
DROP TABLE mv_col;
DROP TABLE mv_tbl;
DROP TABLE rmv;
DROP TABLE mv_none;
DROP TABLE mv_to;
DROP TABLE to_target;
DROP TABLE mv_key;
DROP TABLE key_alias;
DROP TABLE key_target;
DROP TABLE del_alias;
DROP TABLE del_target;
DROP TABLE src;
