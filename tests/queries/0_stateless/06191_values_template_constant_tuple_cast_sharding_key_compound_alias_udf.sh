#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The names of SQL UDFs are global, so the name of the function contains the name of the database of the test.
FUNCTION_NAME="f_06191_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery "
-- With \`enable_named_columns_in_function_tuple\`, the aliases of the arguments of a \`tuple\` inside an argument that must be
-- a constant (\`transform\`) or inside a \`CAST\` in \`formatRow\` do not name its elements in an expression template of \`VALUES\`,
-- so the \`CAST\` to a named tuple matches the elements by position, as before.
DROP TABLE IF EXISTS t_values_06191;
CREATE TABLE t_values_06191 (id UInt64, s String) ENGINE = Memory;
SET enable_named_columns_in_function_tuple = 1;
INSERT INTO t_values_06191 VALUES
    (1, transform(toUInt8(true), [toUInt8(true)], [toString(CAST(tuple(toUInt8(true) AS b, toUInt8(false) AS a), 'Tuple(a UInt8, b UInt8)'))], '')),
    (2, transform(toUInt8(true), [toUInt8(true)], [toString(CAST(tuple(toUInt8(true) AS b, toUInt8(false) AS a), 'Tuple(a UInt8, b UInt8)'))], ''));
INSERT INTO t_values_06191 VALUES
    (3, formatRow('CSV', CAST(tuple(toUInt8(true) AS b, toUInt8(false) AS a), 'Tuple(a UInt8, b UInt8)'))),
    (4, formatRow('CSV', CAST(tuple(toUInt8(true) AS b, toUInt8(false) AS a), 'Tuple(a UInt8, b UInt8)')));
SELECT id, s FROM t_values_06191 ORDER BY id;
DROP TABLE t_values_06191;
SET enable_named_columns_in_function_tuple = 0;

-- A compound alias in a sharding key means the aliased expression, and not the column of the same name.
-- The shards do not exist: the rows stay in the queue, and the flush at \`DROP TABLE\` fails.
SET send_logs_level = 'fatal';
DROP TABLE IF EXISTS t_dst_06191;
CREATE TABLE t_dst_06191 (a UInt64, b UInt64, \`c.x\` UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', (a AS \`c.x\`) + c.x);
SYSTEM STOP DISTRIBUTED SENDS t_dst_06191;
INSERT INTO t_dst_06191 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_06191';
DROP TABLE t_dst_06191;

-- The reference to a compound alias that has an alias itself also means the aliased expression.
DROP TABLE IF EXISTS t_dst_ref_06191;
CREATE TABLE t_dst_ref_06191 (a UInt64, \`c.x\` UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', (a AS \`c.x\`) + (c.x AS z));
SYSTEM STOP DISTRIBUTED SENDS t_dst_ref_06191;
INSERT INTO t_dst_ref_06191 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_ref_06191';
DROP TABLE t_dst_ref_06191;

-- The new name of a compound alias does not shadow a column of the same name.
DROP TABLE IF EXISTS t_dst_collision_06191;
CREATE TABLE t_dst_collision_06191 (a UInt64, __sharding_key_compound_alias_0 UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', (a AS \`c.x\`) + __sharding_key_compound_alias_0);
SYSTEM STOP DISTRIBUTED SENDS t_dst_collision_06191;
INSERT INTO t_dst_collision_06191 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_collision_06191';
DROP TABLE t_dst_collision_06191;

-- The SQL UDFs in the sharding key of \`remote\` are inlined before an \`if\` with a constant condition is folded.
DROP FUNCTION IF EXISTS ${FUNCTION_NAME};
CREATE FUNCTION ${FUNCTION_NAME} AS x -> if(toInt8(1), x, x + 1);
SELECT * FROM remote('127.0.0.1', numbers(1), ${FUNCTION_NAME}(number));
DROP FUNCTION ${FUNCTION_NAME};
"
