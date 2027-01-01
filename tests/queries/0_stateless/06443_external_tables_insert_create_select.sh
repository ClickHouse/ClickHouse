#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS external_data_dst"
trap '$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS external_data_dst"' EXIT

$CLICKHOUSE_CLIENT --query "CREATE TABLE external_data_dst (id UInt32) ENGINE = MergeTree ORDER BY id"

# `CREATE TABLE ... AS SELECT` is checked with a temporary table: in a `Replicated` database the table is filled
# by the DDL worker of each replica, which does not have the external data of the client's query.
echo 1 > "${CLICKHOUSE_TMP}/external_data_src.tsv"
$CLICKHOUSE_CLIENT --query "CREATE TEMPORARY TABLE tmp_ctas AS SELECT id FROM src; INSERT INTO external_data_dst SELECT id FROM tmp_ctas" \
    --external --name=src --file="${CLICKHOUSE_TMP}/external_data_src.tsv" --structure='id UInt32'
$CLICKHOUSE_CLIENT --query "INSERT INTO external_data_dst SELECT id FROM src" \
    --external --name=src --file=- --structure='id UInt32' <<< 2

# The destination can be bound entirely by the statement or its enclosing `EXPLAIN`.
$CLICKHOUSE_CLIENT --query "CREATE TEMPORARY TABLE {dst:Identifier} AS (SELECT id FROM src) SETTINGS param_dst='tmp_dst'" \
    --external --name=src --file=- --structure='id UInt32' <<< 3
$CLICKHOUSE_CLIENT --query "EXPLAIN AST (INSERT INTO {dst:Identifier} SELECT id FROM src) SETTINGS param_dst='external_data_dst'" \
    --external --name=src --file=- --structure='id UInt32' <<< 3 | grep -oF 'Identifier external_data_dst'

# The query's `SETTINGS` overrides the command-line parameter and makes the destination collide.
$CLICKHOUSE_CLIENT --param_dst=other --query "INSERT INTO {dst:Identifier} SETTINGS param_dst='external_data_dst' SELECT toUInt32(4)" \
    --external --name=external_data_dst --file=- --structure='id UInt32' <<< 3 2>&1 | grep -oF BAD_ARGUMENTS

$CLICKHOUSE_CLIENT --query "SELECT id FROM external_data_dst ORDER BY id"
