#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t SELECT number FROM numbers(16);
"

# Settings of BACKUP itself, from parameters of the client and from SET param_*.
$CLICKHOUSE_CLIENT --param_bid="${CLICKHOUSE_TEST_UNIQUE_NAME}_1" --param_n=3 -q "
BACKUP TABLE t TO Null SETTINGS id = {bid:String}, compression_level = {n:UInt64} FORMAT Null"

$CLICKHOUSE_CLIENT -m -q "
SET param_bid = '${CLICKHOUSE_TEST_UNIQUE_NAME}_2';
SET param_n = 5;
BACKUP TABLE t TO Null SETTINGS id = {bid:String} FORMAT Null;
BACKUP TABLE t TO Null SETTINGS id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_3', compression_level = {n:UInt64} FORMAT Null;
"

$CLICKHOUSE_CLIENT -q "
SELECT replaceOne(id, '${CLICKHOUSE_TEST_UNIQUE_NAME}', ''), status, settings['compression_level']
FROM system.backups WHERE startsWith(id, '${CLICKHOUSE_TEST_UNIQUE_NAME}') ORDER BY id"

# The values take effect: structure_only leaves the data out, allow_non_empty_tables lets RESTORE append.
$CLICKHOUSE_CLIENT -m --param_so=true --param_allow=true -q "
BACKUP TABLE t TO Memory('${CLICKHOUSE_TEST_UNIQUE_NAME}_so') SETTINGS structure_only = {so:Bool} FORMAT Null;
RESTORE TABLE t AS t_so FROM Memory('${CLICKHOUSE_TEST_UNIQUE_NAME}_so') FORMAT Null;
SELECT count() FROM t_so;
BACKUP TABLE t TO Memory('${CLICKHOUSE_TEST_UNIQUE_NAME}_full') FORMAT Null;
RESTORE TABLE t FROM Memory('${CLICKHOUSE_TEST_UNIQUE_NAME}_full') SETTINGS allow_non_empty_tables = {allow:Bool} FORMAT Null;
SELECT count() FROM t;
"

# A setting of the query from a parameter still reaches the query.
$CLICKHOUSE_CLIENT --param_time=0.000001 -q "
BACKUP TABLE t TO Null SETTINGS max_execution_time = {time:Float64} FORMAT Null" 2>&1 | grep -o "TIMEOUT_EXCEEDED" | head -n1

$CLICKHOUSE_CLIENT -q "DROP TABLE t_so; DROP TABLE t"
