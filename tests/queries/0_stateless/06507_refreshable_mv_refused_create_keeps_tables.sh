#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: a refreshable view without APPEND needs a database that can exchange tables.
# no-replicated-database: such a database refuses this view for another reason.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A refused refreshable view creates no inner table and drops no table with one of the names that it uses.
# The checks that need the UUID of a view are here too.

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
uuid_buffer=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
uuid_memory=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
uuid_ts=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE src (a UInt64) ENGINE = Memory;
CREATE TABLE base (a UInt64) ENGINE = Memory;

CREATE TABLE \`.tmp.inner_id.$uuid\` ENGINE = Memory AS SELECT 1 AS a;
CREATE TABLE \`.inner_id.$uuid\` ENGINE = Memory AS SELECT 2 AS a;
CREATE MATERIALIZED VIEW v UUID '$uuid' REFRESH AFTER 1 YEAR
    ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
SELECT 'older table', a FROM \`.tmp.inner_id.$uuid\`;
SELECT 'older table', a FROM \`.inner_id.$uuid\`;

-- ATTACH with a full definition is checked like CREATE.
CREATE TABLE t_alias ENGINE = Alias('base');
ATTACH MATERIALIZED VIEW v UUID '$uuid' REFRESH AFTER 1 YEAR TO t_alias (a UInt64) EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }

-- A refresh copies the definition of the target, so a detached inner table does not matter.
CREATE MATERIALIZED VIEW mv_buffer UUID '$uuid_buffer' ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) AS SELECT a FROM src;
CREATE MATERIALIZED VIEW mv_memory UUID '$uuid_memory' ENGINE = Memory AS SELECT a FROM src;
SET enable_time_series_table = 1;
CREATE TABLE samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = Memory;
CREATE TABLE ts_buffer UUID '$uuid_ts' ENGINE = TimeSeries SETTINGS version = 9
    SAMPLES ENGINE = Buffer(currentDatabase(), 'samples', 1, 100, 100, 100, 100, 100000, 100000);
DETACH TABLE \`.inner_id.$uuid_buffer\`;
DETACH TABLE \`.inner_id.$uuid_memory\`;
DETACH TABLE \`.inner_id.samples.$uuid_ts\`;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO mv_buffer EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO ts_buffer EMPTY AS SELECT 'm' AS metric_name; -- { serverError BAD_ARGUMENTS }
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 YEAR TO mv_memory EMPTY AS SELECT a FROM src;
SELECT 'created', name FROM system.tables WHERE database = currentDatabase() AND name = 'v';
ATTACH TABLE \`.inner_id.$uuid_buffer\`;
ATTACH TABLE \`.inner_id.$uuid_memory\`;
ATTACH TABLE \`.inner_id.samples.$uuid_ts\`;

DROP TABLE v, mv_buffer, mv_memory, ts_buffer, samples, t_alias, \`.tmp.inner_id.$uuid\`, \`.inner_id.$uuid\`, base, src;
"
