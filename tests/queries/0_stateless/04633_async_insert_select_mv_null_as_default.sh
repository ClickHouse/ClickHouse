#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `INSERT INTO mv SELECT` on the async insert queue route keeps `insert_null_as_default` for a `Nullable`
# view column over a non-`Nullable` target column.

SETTINGS="async_insert = 1, wait_for_async_insert = 1, async_insert_select_as_async_insert = 1, insert_null_as_default = 1, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_ms = 1, enable_parallel_replicas = 0"
CLICKHOUSE_CLIENT_DEBUG_LOGS=${CLICKHOUSE_CLIENT/--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=debug}

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE src (n Nullable(UInt64)) ENGINE = Null;
    CREATE TABLE dst (n UInt64 DEFAULT 42) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT n FROM src;
"

${CLICKHOUSE_CLIENT_DEBUG_LOGS} -q "INSERT INTO mv SELECT NULL SETTINGS $SETTINGS" 2>&1 >/dev/null |
    grep -oE "INSERT \.\.\. SELECT (is eligible for the asynchronous insert queue route|will be executed synchronously \(reason: [^)]*\))" | head -1
${CLICKHOUSE_CLIENT} -q "SELECT n FROM dst"
