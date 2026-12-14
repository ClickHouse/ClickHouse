-- Tags: no-replicated-database, no-random-detach
-- Tag no-replicated-database: tables of `Replicated` databases are not reattached.
-- Tag no-random-detach: the test sets `reattach_tables_before_query_execution_probability` itself.

-- `reattach_tables_before_query_execution_probability` must keep the action locks taken through an `Overlay` database:
-- it creates a new `StorageAlias` on every lookup, so the lock must be found by the source table, not by the alias object.

SET enable_database_overlay = 1;

CREATE TABLE mt (x UInt64) ENGINE = MergeTree ORDER BY x;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay({CLICKHOUSE_DATABASE:String});

SYSTEM STOP MERGES {CLICKHOUSE_DATABASE_1:Identifier}.mt;
INSERT INTO mt VALUES (1);
INSERT INTO mt VALUES (2);

SELECT 1 SETTINGS reattach_tables_before_query_execution_probability = 1;

OPTIMIZE TABLE mt FINAL SETTINGS optimize_throw_if_noop = 1; -- { serverError ABORTED }
SELECT 'overlay, stopped merges', count() FROM system.parts WHERE database = currentDatabase() AND table = 'mt' AND active;

-- `SYSTEM START MERGES` through another alias object of the same overlay releases the lock.
SYSTEM START MERGES {CLICKHOUSE_DATABASE_1:Identifier}.mt;
OPTIMIZE TABLE mt FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT 'overlay, started merges', count() FROM system.parts WHERE database = currentDatabase() AND table = 'mt' AND active;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
