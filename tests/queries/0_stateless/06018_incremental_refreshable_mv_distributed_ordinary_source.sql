-- Tags: atomic-database, shard
-- The cursor of a shard of a `Distributed` source of an incremental refresh records the identity of the underlying
-- table, so that a refresh does not resume from the positions of a table that was replaced. A table in an `Ordinary`
-- database has no UUID, so the refresh fails instead of reporting a cursor without the identity.

SET send_logs_level = 'fatal';

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
SET allow_deprecated_database_ordinary = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.src (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.src VALUES (1);

CREATE TABLE ord_d (a UInt64) ENGINE = Distributed(test_shard_localhost, {CLICKHOUSE_DATABASE_1:String}, src);
CREATE TABLE ord_tgt_remote (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE ord_tgt_local (a UInt64) ENGINE = MergeTree ORDER BY a;

-- The shard is read through a connection, and directly.
CREATE MATERIALIZED VIEW ord_mv_remote REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO ord_tgt_remote EMPTY
    AS SELECT a FROM ord_d SETTINGS prefer_localhost_replica = 0;
CREATE MATERIALIZED VIEW ord_mv_local REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO ord_tgt_local EMPTY
    AS SELECT a FROM ord_d SETTINGS prefer_localhost_replica = 1;

SYSTEM REFRESH VIEW ord_mv_remote;
SYSTEM WAIT VIEW ord_mv_remote; -- { serverError REFRESH_FAILED }
SYSTEM REFRESH VIEW ord_mv_local;
SYSTEM WAIT VIEW ord_mv_local; -- { serverError REFRESH_FAILED }
SELECT view, exception LIKE '%has no UUID%' FROM system.view_refreshes
WHERE database = currentDatabase() ORDER BY view;
SELECT count() FROM ord_tgt_remote;
SELECT count() FROM ord_tgt_local;

DROP TABLE ord_mv_remote;
DROP TABLE ord_mv_local;
DROP TABLE ord_tgt_remote;
DROP TABLE ord_tgt_local;
DROP TABLE ord_d;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
