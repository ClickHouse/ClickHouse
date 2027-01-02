-- Tags: no-ordinary-database, no-fasttest

DROP TABLE IF EXISTS keeper_map_drop_if_empty SYNC;

CREATE TABLE keeper_map_drop_if_empty (key UInt64, value String) ENGINE = KeeperMap('/' || currentDatabase() || '/keeper_map_drop_if_empty') PRIMARY KEY key;
INSERT INTO keeper_map_drop_if_empty VALUES (1, 'a'), (2, 'b'), (3, 'c');
SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'keeper_map_drop_if_empty';

DROP TABLE IF EMPTY keeper_map_drop_if_empty; -- { serverError TABLE_NOT_EMPTY }
SELECT key, value FROM keeper_map_drop_if_empty ORDER BY key;

TRUNCATE TABLE keeper_map_drop_if_empty;
DROP TABLE IF EMPTY keeper_map_drop_if_empty SYNC;
