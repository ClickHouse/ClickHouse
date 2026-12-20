#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-flaky-check, no-parallel, no-replicated-database
# msan: too slow
# no-parallel: thread starvation leads to flakiness
# no-replicated-database: the replicated DDL log runs the concurrent CREATE and DROP one at a time, ~65 ms each

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

yes 'CREATE TABLE IF NOT EXISTS table (x UInt8) ENGINE = MergeTree ORDER BY tuple();' | head -n 1000 | $CLICKHOUSE_CLIENT &
yes 'DROP TABLE IF EXISTS table;' | head -n 1000 | $CLICKHOUSE_CLIENT &
wait

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS table"
