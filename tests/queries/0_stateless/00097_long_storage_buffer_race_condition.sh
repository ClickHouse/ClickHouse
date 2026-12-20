#!/usr/bin/env bash
# Tags: race, no-parallel, no-flaky-check, no-msan, no-replicated-database
#  - no-parallel: FIXME start to timeout on bigger machines under high load, no-flaky-check - too long
#  - no-replicated-database: each DDL waits ~65 ms for the other replicas, so DROP never comes right after CREATE (~130 s)

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
[ "$NO_SHELL_CONFIG" ] || . "$CURDIR"/../shell_config.sh

seq 1 1000 | sed -r 's/.+/CREATE TABLE IF NOT EXISTS buf_00097 (a UInt8) ENGINE = Buffer('$CLICKHOUSE_DATABASE', b, 1, 1, 1, 1, 1, 1, 1); DROP TABLE buf_00097;/' | $CLICKHOUSE_CLIENT -n
