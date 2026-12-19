-- Tags: no-replicated-database
-- no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

-- `TRUNCATE TABLE IF EMPTY` and `DROP TABLE IF EMPTY` of a `TimeSeries` table in a `lazy_load_tables` database
-- must load its deferred inner tables to count the rows: an unknown count must not let nonempty data be removed.

SET allow_experimental_time_series_table = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts ENGINE = TimeSeries;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts_empty ENGINE = TimeSeries;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 7)]);

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

TRUNCATE TABLE IF EMPTY {CLICKHOUSE_DATABASE_1:Identifier}.ts; -- { serverError TABLE_NOT_EMPTY }
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.ts;

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

DROP TABLE IF EMPTY {CLICKHOUSE_DATABASE_1:Identifier}.ts SYNC; -- { serverError TABLE_NOT_EMPTY }
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.ts;

DROP TABLE IF EMPTY {CLICKHOUSE_DATABASE_1:Identifier}.ts_empty SYNC;
EXISTS TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts_empty;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
