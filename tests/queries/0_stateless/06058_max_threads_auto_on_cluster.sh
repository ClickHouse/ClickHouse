#!/usr/bin/env bash
# Tags: no-replicated-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A distributed DDL query runs on its hosts with the settings of the initiator, and an automatic `max_threads` stays automatic.
$CLICKHOUSE_CLIENT --max_threads=auto --distributed_ddl_output_mode=none -q "
    CREATE TABLE ${CLICKHOUSE_DATABASE}.t_06058 ON CLUSTER test_shard_localhost ENGINE = Memory
    AS SELECT startsWith(value, 'auto(') AS auto FROM system.settings WHERE name = 'max_threads'"
$CLICKHOUSE_CLIENT -q "SELECT auto FROM ${CLICKHOUSE_DATABASE}.t_06058; DROP TABLE ${CLICKHOUSE_DATABASE}.t_06058"
