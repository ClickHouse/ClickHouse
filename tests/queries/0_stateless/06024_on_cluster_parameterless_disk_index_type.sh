#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An index type without parameters whose name starts like the function `disk` is not a disk definition, also with
# `ON CLUSTER`: the query fails with an error, and the server keeps running.

db="${CLICKHOUSE_DATABASE}_atomic"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $db SYNC"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE TABLE $db.t (x UInt32) ENGINE = MergeTree ORDER BY x;"

${CLICKHOUSE_CLIENT} -q "ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD INDEX idx x TYPE disk GRANULARITY 1" 2>&1 \
    | grep -o '([A-Z_]*)' | head -1
${CLICKHOUSE_CLIENT} -q "SELECT 1"
