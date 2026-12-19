#!/usr/bin/env bash
# `clickhouse-client` parses inline `VALUES` itself and runs their scalar subqueries. Without a stateless worker client of its own,
# a subquery with `make_distributed_plan = 1` runs locally.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The client logs its fallback to local execution at Information on stderr.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --log-level warning"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_values_dp; CREATE TABLE t_values_dp (n UInt8, x UInt64) ENGINE = Memory"

CLIENT_PARSES_VALUES=(--async_insert 0 --send_table_structure_on_insert_with_inline_data 1 --make_distributed_plan 1 --distributed_plan_execute_locally 0)
$CLICKHOUSE_CLIENT "${CLIENT_PARSES_VALUES[@]}" --distributed_plan_fallback_to_local_execution 1 \
    --query "INSERT INTO t_values_dp VALUES (1, (SELECT max(number) FROM numbers(10)))"
$CLICKHOUSE_CLIENT "${CLIENT_PARSES_VALUES[@]}" --distributed_plan_fallback_to_local_execution 0 \
    --query "INSERT INTO t_values_dp VALUES (2, (SELECT max(number) FROM numbers(10)))" 2>&1 | grep -o -m1 'requires stateless workers'

$CLICKHOUSE_CLIENT -q "SELECT n, x FROM t_values_dp ORDER BY n; DROP TABLE t_values_dp"

# `clickhouse-local` has no stateless worker client either.
$CLICKHOUSE_LOCAL --make_distributed_plan 1 --distributed_plan_execute_locally 0 -q "SELECT max(number) FROM numbers(10)"
