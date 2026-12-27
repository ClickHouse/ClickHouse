#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With the default `short_circuit_function_evaluation = 'enable'`, the lazily executed arguments are the ones with
# expensive or throwing functions. `LIKE` with a constant pattern is expensive but cannot throw, so when almost all
# rows pass the first condition, the adaptive mode switches it to eager execution: filtering the strings costs more
# than it saves. `intDiv` by a column throws on zero, which only the rows filtered out by the short circuit contain,
# so it must stay lazy. `AdaptiveShortCircuitEagerExecutions` counts the eager executions of such arguments.

SETTINGS="short_circuit_function_evaluation = 'enable', max_threads = 1, max_block_size = 8192, compile_expressions = 0, enable_parallel_replicas = 0"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t (ok UInt8, d UInt8, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
    INSERT INTO t SELECT number % 100 != 0, number % 100 != 0, repeat(toString(number % 10), 64) FROM numbers(200000);"

run()
{
    local name=$1 query=$2
    local static_result adaptive_result switched=0 results_match=1
    static_result=$(${CLICKHOUSE_CLIENT} --query "$query SETTINGS $SETTINGS, enable_adaptive_short_circuit_lazy_execution = 0")
    # The decision is based on wall-clock measurements, so on a heavily loaded machine an unlucky run can keep
    # the argument lazy. Retry a few times; an argument that cannot be switched is never switched in any attempt.
    for attempt in {1..5}
    do
        local query_id="${CLICKHOUSE_DATABASE}_${name}_${attempt}"
        adaptive_result=$(${CLICKHOUSE_CLIENT} --query_id "$query_id" --query "$query SETTINGS $SETTINGS, enable_adaptive_short_circuit_lazy_execution = 1")
        [ "$adaptive_result" = "$static_result" ] || results_match=0

        ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
        switched=$(${CLICKHOUSE_CLIENT} --query "
            SELECT ProfileEvents['AdaptiveShortCircuitEagerExecutions'] > 0
            FROM system.query_log
            WHERE current_database = currentDatabase() AND query_id = '$query_id' AND type = 'QueryFinish'")
        [ "$switched" = "1" ] && break
    done
    echo -e "$name\t$static_result\t$results_match\t$switched"
}

run like "SELECT sum(ok AND s LIKE '%11%') FROM t"
run starts_with "SELECT sum(ok AND startsWith(s, '22')) FROM t"
run int_div "SELECT sum(ok AND intDiv(10, d) > 0) FROM t"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
