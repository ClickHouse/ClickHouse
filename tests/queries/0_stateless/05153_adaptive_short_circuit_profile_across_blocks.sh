#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the `Parquet` row-subgroup case below needs the Parquet format, which the
# fast-test build does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `enable_adaptive_short_circuit_lazy_execution` revisits a decision only after a whole round of rows was
# profiled, so an adaptive `ExpressionActions` instance must survive many blocks to change anything at all.
# The paths which execute an expression once per block from a thread that is not known in advance - a
# `Parquet` row subgroup, a hash join probe block - lease a pooled instance instead of building a new one
# for every block. `AdaptiveShortCircuitEagerExecutions` counts the actions which the static short-circuit
# schedule would have executed lazily and the heuristic decided to execute eagerly instead, so it can only
# be non-zero if the profile of the earlier blocks was preserved. Parallel replicas are disabled: they split
# the rows between the replicas, so every adaptive instance would see only a few rounds of rows. The join algorithm is
# pinned to the hash join, whose residual is checked below. The index
# granularity is pinned: a tiny randomized granularity (e.g. 111 rows) splits the tables into thousands of
# granules, which makes every insert and scan take tens of seconds in sanitizer builds. The sizes of the
# `Parquet` row groups and of the blocks read from them are pinned for a similar reason: the randomized
# 1000-row row groups and blocks make the fixed cost of a function call dominate the per-row measurements,
# so on a loaded machine the heuristic can keep every action lazy in all the attempts.

SETTINGS="SETTINGS short_circuit_function_evaluation = 'force_enable', enable_adaptive_short_circuit_lazy_execution = 1, max_block_size = 8192, max_threads = 1, enable_parallel_replicas = 0, input_format_parquet_max_block_size = 8192, join_algorithm = 'hash'"

function check_profile_is_preserved()
{
    local name="$1"
    local query="$2"

    # The result must not depend on the adaptive decisions.
    local static_result
    static_result=$(${CLICKHOUSE_CLIENT} --query "$query SETTINGS short_circuit_function_evaluation = 'force_enable', enable_adaptive_short_circuit_lazy_execution = 0, max_block_size = 8192, max_threads = 1, enable_parallel_replicas = 0, input_format_parquet_max_block_size = 8192, join_algorithm = 'hash'")

    # The decision is based on wall-clock measurements, so on a heavily loaded machine (e.g. in the flaky
    # check, or a sanitizer job close to its timeout) an unlucky run can keep every action lazy. Retry: if the
    # profile of the earlier blocks is lost, no action is ever switched to eager execution, so the check still
    # catches that, and a successful attempt stops the loop, so the retries cost nothing in a normal run.
    local adaptive_result
    local results_match=1
    local switched=0
    for attempt in {1..10}
    do
        local query_id="${CLICKHOUSE_DATABASE}_${name}_${attempt}"
        adaptive_result=$(${CLICKHOUSE_CLIENT} --query_id "$query_id" --query "$query $SETTINGS")
        [ "$adaptive_result" = "$static_result" ] || results_match=0

        ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
        switched=$(${CLICKHOUSE_CLIENT} --query "
            SELECT ProfileEvents['AdaptiveShortCircuitEagerExecutions'] > 0
            FROM system.query_log
            WHERE current_database = currentDatabase() AND query_id = '$query_id' AND type = 'QueryFinish'")
        [ "$switched" = "1" ] && break
    done
    echo -e "$name\t$results_match\t$switched"
}

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE probe (b0 UInt8, b1 UInt8, b2 UInt8) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
    INSERT INTO probe SELECT number % 2, number % 3 != 0, number % 5 != 0 FROM numbers(500000);"

# A filter of the query pipeline: the lazily executed `and` is so cheap that filtering the rows out and
# expanding the result back costs more than executing it on every row.
check_profile_is_preserved "pipeline_filter" "SELECT count() FROM probe WHERE if(b0, and(b1, b2), 0)"

# The residual `JOIN ON` expression of a mixed hash join is executed once per probe block.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE probe_left (k UInt64, b0 UInt8, b1 UInt8) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
    CREATE TABLE probe_right (k UInt64, c0 UInt8) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
    INSERT INTO probe_left SELECT number % 500, number % 2, number % 3 != 0 FROM numbers(500000);
    INSERT INTO probe_right SELECT number, number % 7 != 0 FROM numbers(500);"

# A `LEFT JOIN` keeps the condition in the join: an `INNER JOIN` condition would be extracted into a filter
# after the join, which is a pipeline filter like the one above and would not exercise the pooled residual.
HASH_JOIN_QUERY="
    SELECT count(), sum(r.c0) FROM probe_left AS l LEFT JOIN probe_right AS r
    ON l.k = r.k AND if(l.b0, and(l.b1, r.c0), 0)"

# The adaptive expression must be the residual filter of the hash join and nowhere else in the plan.
${CLICKHOUSE_CLIENT} --query "EXPLAIN actions = 1 $HASH_JOIN_QUERY $SETTINGS" \
    | grep -c 'if(' | sed 's/^/hash_join_plan_if_occurrences\t/'
${CLICKHOUSE_CLIENT} --query "EXPLAIN actions = 1 $HASH_JOIN_QUERY $SETTINGS" \
    | grep -c 'Residual filter: if(' | sed 's/^/hash_join_residual_filter\t/'

check_profile_is_preserved "hash_join_residual" "$HASH_JOIN_QUERY"

# The `PREWHERE` expression of the native `Parquet` reader is executed once per row subgroup.
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet', Parquet)
    SELECT number % 2 AS b0, toUInt8(number % 3 != 0) AS b1, toUInt8(number % 5 != 0) AS b2
    FROM numbers(1000000) SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_row_group_size = 100000, output_format_parquet_row_group_size_bytes = '512Mi'"

check_profile_is_preserved "parquet_prewhere" "
    SELECT count() FROM file('${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet', Parquet) PREWHERE if(b0, and(b1, b2), 0)"

${CLICKHOUSE_CLIENT} --query "DROP TABLE probe"
${CLICKHOUSE_CLIENT} --query "DROP TABLE probe_left"
${CLICKHOUSE_CLIENT} --query "DROP TABLE probe_right"
