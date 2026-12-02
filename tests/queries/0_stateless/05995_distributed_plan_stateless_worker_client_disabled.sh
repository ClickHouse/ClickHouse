#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-local` has no `stateless_worker_client` configuration, so its Stateless Worker client is disabled.
function error_of_distributed_plan()
{
    $CLICKHOUSE_LOCAL -q "SELECT sum(number) FROM numbers(10) SETTINGS make_distributed_plan = 1 $1" 2>&1 \
        | grep -o -E '\([A-Z][A-Z_]+\)' | tail -n 1
}

echo 'rule-based planner'
error_of_distributed_plan ""

echo 'Cascades'
error_of_distributed_plan ", enable_cascades_optimizer = 1"

echo 'Cascades, named worker cluster'
error_of_distributed_plan ", enable_cascades_optimizer = 1, distributed_plan_worker_cluster = 'some_cluster'"

echo 'Cascades, local execution without a worker count does not need the client'
error_of_distributed_plan ", enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1"
