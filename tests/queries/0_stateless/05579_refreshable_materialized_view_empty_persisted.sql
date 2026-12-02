-- Tags: no-replicated-database, no-ordinary-database
-- Tag no-ordinary-database: a refreshable materialized view needs an Atomic database.
-- Tag no-replicated-database: a Replicated database rejects a plain DETACH TABLE.

CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dst_empty (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dst_not_empty (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO src VALUES (1);

-- EMPTY means "skip the initial refresh", so it is not a one-shot action: it has to stay in the
-- stored definition. Otherwise the view refreshes as soon as it is loaded again and replaces its
-- target table. The schedule is far in the future so that nothing fires while the test runs.
CREATE MATERIALIZED VIEW mv_empty
REFRESH EVERY 1 YEAR TO dst_empty EMPTY
AS SELECT max(id) AS id FROM src;

CREATE MATERIALIZED VIEW mv_not_empty
REFRESH EVERY 1 YEAR TO dst_not_empty
AS SELECT max(id) AS id FROM src;

SYSTEM STOP VIEW mv_empty;
SYSTEM STOP VIEW mv_not_empty;

-- The view that was created EMPTY keeps the keyword, and the one that was not does not.
SELECT countSubstrings(create_table_query, ' EMPTY') AS keeps_empty
FROM system.tables
WHERE database = currentDatabase() AND name = 'mv_empty';

SELECT countSubstrings(create_table_query, ' EMPTY') AS keeps_empty
FROM system.tables
WHERE database = currentDatabase() AND name = 'mv_not_empty';

-- The definition is read again when the view is loaded, so the keyword has to survive a reload.
-- This is the reported symptom: after a DETACH/ATTACH the view lost EMPTY and refreshed its target.
DETACH TABLE mv_empty;
ATTACH TABLE mv_empty;

SELECT countSubstrings(create_table_query, ' EMPTY') AS keeps_empty_after_reload
FROM system.tables
WHERE database = currentDatabase() AND name = 'mv_empty';

-- A plain table keeps its own EMPTY handling: there it is a one-shot action, so it stays out of the
-- stored definition and the table is still not filled by the INSERT SELECT.
CREATE TABLE plain_empty ENGINE = MergeTree ORDER BY tuple() EMPTY
AS SELECT * FROM src;
SELECT count() FROM plain_empty;

SELECT countSubstrings(create_table_query, ' EMPTY') AS plain_keeps_empty
FROM system.tables
WHERE database = currentDatabase() AND name = 'plain_empty';

DROP TABLE mv_empty SYNC;
DROP TABLE mv_not_empty SYNC;
