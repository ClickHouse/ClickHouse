-- Tests the `owner_table` column of `system.tables`: for an inner table, the materialized view or the `TimeSeries` table owning it.

SET allow_experimental_time_series_table = 1;

-- In an Atomic database inner tables are named after the UUIDs of their owners, so renamed owners are found too.
CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM src;
CREATE TABLE metrics ENGINE = TimeSeries;
RENAME TABLE mv TO mv_renamed;
RENAME TABLE metrics TO metrics_renamed;

SELECT 'Atomic:';
SELECT replaceRegexpOne(name, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$', '<uuid>') AS table, owner_table
FROM system.tables WHERE database = currentDatabase() ORDER BY owner_table, table;

-- In an Ordinary database inner tables are named after their owners.
SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'fatal'; -- the server warns that the Ordinary engine is deprecated
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM src;
CREATE TABLE metrics ENGINE = TimeSeries;

-- Only named like inner tables: an unknown and the nil UUID, a table which is not a view,
-- a view and a `TimeSeries` table which don't own them, and the `TO` table of a view.
CREATE TABLE `.inner_id.11111111-2222-3333-4444-555555555555` (x UInt64) ENGINE = Memory;
CREATE TABLE `.inner_id.00000000-0000-0000-0000-000000000000` (x UInt64) ENGINE = Memory;
CREATE TABLE `.inner.src` (x UInt64) ENGINE = Memory;
CREATE TABLE `.inner.tags.mv` (x UInt64) ENGINE = Memory;
CREATE TABLE `.inner.metrics` (x UInt64) ENGINE = Memory;
CREATE TABLE `.inner.mv_to` (x UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_to TO `.inner.mv_to` AS SELECT x FROM src;

SELECT 'Ordinary:';
SELECT name, owner_table FROM system.tables WHERE database = currentDatabase() ORDER BY owner_table, name;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
