-- A mutation killed after its table is renamed in an Ordinary database must not come back on reattach.

SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'fatal'; -- the server warns that the Ordinary engine is deprecated
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1);
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t DELETE WHERE throwIf(id >= 0) SETTINGS mutations_sync = 0;

RENAME TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t TO {CLICKHOUSE_DATABASE_1:Identifier}.renamed;
KILL MUTATION WHERE database = {CLICKHOUSE_DATABASE_1:String} AND table = 'renamed' SYNC FORMAT Null;
SELECT count() FROM system.mutations WHERE database = {CLICKHOUSE_DATABASE_1:String} AND table = 'renamed';

DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.renamed SYNC;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.renamed;
SELECT count() FROM system.mutations WHERE database = {CLICKHOUSE_DATABASE_1:String} AND table = 'renamed';

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
