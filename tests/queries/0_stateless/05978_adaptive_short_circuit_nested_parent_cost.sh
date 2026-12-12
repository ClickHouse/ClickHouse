#!/usr/bin/env bash
# Tags: no-sanitizers
# The adaptive decision is based on the measured wall-clock costs, and the sanitizers change the relative
# cost of the mask operations and of `compareSubstrings` so much that the short-circuiting can look non-beneficial.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `and` is executed lazily under an outer `if` which selects a quarter of the rows, and its argument
# `compareSubstrings` is executed lazily under the `and` itself. If the `and` was executed eagerly, it would run
# on every row of the block, and `compareSubstrings` would stay lazy under it, still filtering by the mask of
# `and`. So the eager cost of the `and` must keep the filtering of its lazy descendant: only the filtering by
# the mask of the outer `if` disappears.
#
# The fixture is chosen so that the filtering of the long strings by the mask of `and` (the gate passes 98% of
# the rows) is a large part of the cost of the `and`: the eager cost estimated with it is about twice the
# measured lazy cost, while the estimate without it is below the lazy cost. So a cost model which drops the
# mask cost of the lazy descendants switches the `and` to the eager execution in practically every round.
# `compareSubstrings` itself may legitimately be switched: its own mask lets almost all the rows through.

SETTINGS="short_circuit_function_evaluation = 'force_enable', max_threads = 1, max_block_size = 8192, compile_expressions = 0, compile_aggregate_expressions = 0"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_nested_parent (ok UInt8, gate UInt8, s1 String, s2 String) ENGINE = Memory;
    INSERT INTO t_nested_parent
    SELECT number % 4 = 0, number % 50 != 0, repeat('a', 256), concat(repeat('a', 255), 'b')
    FROM numbers(100000)
    SETTINGS max_block_size = 8192, min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;"

QUERY="SELECT sum(if(ok, and(gate, compareSubstrings(s1, s2, 0, 0, 256)), 0)) FROM t_nested_parent"

${CLICKHOUSE_CLIENT} --query "$QUERY SETTINGS $SETTINGS, enable_adaptive_short_circuit_lazy_execution = 0"

# The result must not change, and the `and` must not be switched to the eager execution.
# The decision is based on wall-clock measurements, so on a heavily loaded machine an unlucky run can still
# look non-beneficial. Retry a few times: with the wrong cost model the switch happens in every run.
for _ in {1..5}
do
    result=$(${CLICKHOUSE_CLIENT} --send_logs_level trace --query "$QUERY SETTINGS $SETTINGS, enable_adaptive_short_circuit_lazy_execution = 1" 2> "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.log")
    switches=$(grep -c -E "Lazy execution is not beneficial for and\(" "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.log")
    [ "$switches" = "0" ] && break
done
echo "$result"
echo "$switches"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_nested_parent"
