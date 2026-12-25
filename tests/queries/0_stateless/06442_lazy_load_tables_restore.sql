-- Tags: no-replicated-database
-- The test needs an `Atomic` database with `lazy_load_tables` across reattaches.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE src (k UInt32) ENGINE = ReplacingMergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY k
    AS SELECT k FROM src;
INSERT INTO src SELECT number FROM numbers(5);
INSERT INTO src SELECT number FROM numbers(5, 5);
OPTIMIZE TABLE src FINAL;

-- The view's inner table is still a proxy when the view asks it to back up its data.
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};
BACKUP TABLE mv, TABLE src TO Memory('lazy') FORMAT Null;

TRUNCATE TABLE mv;
TRUNCATE TABLE src;
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};

-- Checking just the definition must leave the table unloaded.
RESTORE TABLE src FROM Memory('lazy') SETTINGS structure_only = 1 FORMAT Null;
SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'src';

-- Restore into the existing table and the view's inner table while both are still unloaded.
RESTORE TABLE src FROM Memory('lazy') FORMAT Null;
RESTORE TABLE mv FROM Memory('lazy') FORMAT Null;
SELECT count(), sum(k) FROM mv;

-- A merged part keeps its level only if `RESTORE` recognized the same table definition.
SELECT rows, level > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active;
USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
