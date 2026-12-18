#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# An `if` with a constant condition is replaced by its branch before the analysis of a sharding key or of a template of `VALUES`.
# The names of SQL UDFs are global, so the name of the function contains the name of the database of the test.
FUNCTION_NAME="f_06188_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery "
-- \`DROP TABLE\` tries to send the queued data to the shards, which do not exist.
SET send_logs_level = 'fatal';

-- The condition defines an alias that is used outside of \`if\`, so the \`if\` is kept and \`c\` means \`1\`, not the column.
DROP TABLE IF EXISTS dst_06188;
CREATE TABLE dst_06188 (a UInt64, b UInt64, c UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', currentDatabase(), 'unused_06188', 'default', '', if(1 AS c, a, b) + c);
SYSTEM STOP DISTRIBUTED SENDS dst_06188;
INSERT INTO dst_06188 SETTINGS distributed_foreground_insert = 0 VALUES (0, 0, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'dst_06188';
DROP TABLE dst_06188;

-- The alias of the taken branch would be replaced by the alias of \`if\`, and it is used, so \`c\` means \`a\`, not the column.
CREATE TABLE dst_06188 (a UInt64, b UInt64, c UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', currentDatabase(), 'unused_06188', 'default', '', (if(1, a AS c, b) AS z) + c);
SYSTEM STOP DISTRIBUTED SENDS dst_06188;
INSERT INTO dst_06188 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'dst_06188';
DROP TABLE dst_06188;

-- An alias of the condition that is not used does not prevent replacing the \`if\` with a condition of type \`Int8\`.
CREATE TABLE dst_06188 (a UInt64, b UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', currentDatabase(), 'unused_06188', 'default', '', if(toInt8(1) AS c, a, b));
DETACH TABLE dst_06188;
ATTACH TABLE dst_06188;
SYSTEM STOP DISTRIBUTED SENDS dst_06188;
INSERT INTO dst_06188 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'dst_06188';
DROP TABLE dst_06188;

-- The branch with an alias becomes an argument of a tuple: it does not give a name to the tuple element.
DROP TABLE IF EXISTS t_tuple_06188;
CREATE TABLE t_tuple_06188 (x Array(Tuple(a UInt8, b UInt8))) ENGINE = Memory;
SET enable_named_columns_in_function_tuple = 1;
INSERT INTO t_tuple_06188 VALUES (arrayMap(x -> tuple(if(1, toUInt8(x) AS b, toUInt8(x + 2)), if(1, toUInt8(x + 1) AS a, toUInt8(x + 3))), [1]));
SET enable_named_columns_in_function_tuple = 0;
SELECT * FROM t_tuple_06188;
DROP TABLE t_tuple_06188;

-- The condition of type \`Int8\` comes from a scalar subquery or from a SQL UDF.
DROP TABLE IF EXISTS t_array_06188;
DROP FUNCTION IF EXISTS ${FUNCTION_NAME};
CREATE TABLE t_array_06188 (x Array(UInt64)) ENGINE = Memory;
CREATE FUNCTION ${FUNCTION_NAME} AS x -> if(toInt8(1), x, x + 1);
"

# The native client parses the data of \`VALUES\` itself, and it can neither run a subquery nor see the SQL UDFs of the server.
# Over HTTP, the server parses it.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "INSERT INTO t_array_06188 VALUES (arrayMap(x -> if(toInt8((SELECT 1)), x, x + 1), [1]))"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "INSERT INTO t_array_06188 VALUES (arrayMap(x -> ${FUNCTION_NAME}(x), [2]))"

$CLICKHOUSE_CLIENT --multiquery "
SELECT * FROM t_array_06188 ORDER BY x;
DROP FUNCTION ${FUNCTION_NAME};
DROP TABLE t_array_06188;
"
