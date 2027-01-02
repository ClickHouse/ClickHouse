-- Tags: no-replicated-database, no-ordinary-database
-- Tag no-ordinary-database: a refreshable materialized view needs an Atomic database.
-- Tag no-replicated-database: a Replicated database rejects a plain DETACH TABLE.

CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dst_empty (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dst_not_empty (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO src VALUES (1);

-- Recreating the view from `SHOW CREATE` should preserve its initial refresh policy.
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

-- Reloading the stored definition must preserve the keyword too.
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
DROP TABLE dst_empty SYNC;
DROP TABLE dst_not_empty SYNC;
DROP TABLE plain_empty SYNC;
DROP TABLE src SYNC;
