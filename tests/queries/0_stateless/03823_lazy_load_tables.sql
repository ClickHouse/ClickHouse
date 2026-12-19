-- Tags: no-replicated-database

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t1 (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t1 VALUES (1, 'hello'), (2, 'world');

-- Use the database so the view's AS clause resolves table names without explicit db prefix.
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE VIEW v1 AS SELECT * FROM t1;

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- After re-attach, MergeTree shows as TableProxy; views load normally.
USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name;

SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.t1 ORDER BY id;

SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name;

-- DROP on an unloaded lazy proxy forces nested load for cleanup.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t2 (x UInt32) ENGINE = MergeTree ORDER BY x;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t2 VALUES (42);

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name = 't2';

DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t2;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't2';

-- Verify views, materialized views, dictionaries, aliases, and table functions are NOT lazy-loaded.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.src (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW {CLICKHOUSE_DATABASE_1:Identifier}.mv ENGINE = MergeTree ORDER BY id AS SELECT id FROM {CLICKHOUSE_DATABASE_1:Identifier}.src;
CREATE DICTIONARY {CLICKHOUSE_DATABASE_1:Identifier}.dict (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.al ENGINE = Alias({CLICKHOUSE_DATABASE_1:String}, 'src');

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name IN ('al', 'src', 'mv') ORDER BY name;
SELECT name FROM system.dictionaries WHERE database = currentDatabase() AND name = 'dict';

-- RENAME on an unloaded lazy proxy.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t3 (id UInt64) ENGINE = MergeTree ORDER BY id;

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE_1:Identifier};
RENAME TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t3 TO {CLICKHOUSE_DATABASE_1:Identifier}.t3_renamed;

-- The rename is visible without re-attaching: the new name is listed, the old one is gone.
SELECT name FROM system.tables WHERE database = currentDatabase() AND name IN ('t3', 't3_renamed');

-- Re-attach so the ALTER below is the first access: whether the rename itself loads the table depends
-- on the database disk.
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE_1:Identifier};

-- ALTER on a lazy proxy triggers loading.
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t3_renamed ADD COLUMN value String DEFAULT 'test';
SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name = 't3_renamed';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't3_renamed' AND name = 'value';

-- A table of the `Remote` engine is loaded at startup, as a `Distributed` table is: it sends its queued inserts.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.rt AS remote('127.0.0.1', {CLICKHOUSE_DATABASE_1:String}, 'src');

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name = 'rt';

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
