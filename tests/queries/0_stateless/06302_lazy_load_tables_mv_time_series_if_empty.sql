-- Tags: no-replicated-database
-- no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

-- `TRUNCATE TABLE IF EMPTY` and `DROP TABLE IF EMPTY` of a materialized view with a `TimeSeries` inner table
-- in a `lazy_load_tables` database must load the deferred inner tables of that `TimeSeries` table to count the rows.

SET allow_experimental_time_series_table = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.src
(
    metric_name String,
    tags Map(String, String),
    samples Array(Tuple(DateTime64(3), Float64))
) ENGINE = Null;
CREATE MATERIALIZED VIEW {CLICKHOUSE_DATABASE_1:Identifier}.mv ENGINE = TimeSeries
    AS SELECT metric_name, tags, samples FROM {CLICKHOUSE_DATABASE_1:Identifier}.src;
CREATE MATERIALIZED VIEW {CLICKHOUSE_DATABASE_1:Identifier}.mv_empty ENGINE = TimeSeries
    AS SELECT metric_name, tags, samples FROM {CLICKHOUSE_DATABASE_1:Identifier}.src WHERE 0;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.src VALUES ('m', map('a', 'b'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 7)]);

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

TRUNCATE TABLE IF EMPTY {CLICKHOUSE_DATABASE_1:Identifier}.mv; -- { serverError TABLE_NOT_EMPTY }
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.mv;

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

DROP TABLE IF EMPTY {CLICKHOUSE_DATABASE_1:Identifier}.mv SYNC; -- { serverError TABLE_NOT_EMPTY }
SELECT count() FROM {CLICKHOUSE_DATABASE_1:Identifier}.mv;

DROP TABLE IF EMPTY {CLICKHOUSE_DATABASE_1:Identifier}.mv_empty SYNC;
EXISTS TABLE {CLICKHOUSE_DATABASE_1:Identifier}.mv_empty;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
