#!/usr/bin/env bash
# Tags: no-tsan
# no-tsan: TSan refuses any query with TOO_DEEP_RECURSION when the stack is this small.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The thread fuzzer makes planning a join over many keys about five times slower.
unset "${!THREAD_FUZZER_@}"

# A join builds one nested `BuildRuntimeFilter` step per key, so the plan is as deep as the number of keys.
# Pretty `EXPLAIN` names every step of the plan, and must not need a stack as deep as the plan.
# A small stack makes a few hundred keys enough.

keys=750
columns=$(seq 0 $((keys - 1)) | sed 's/^/k/;s/$/ UInt64/' | paste -sd,)
using=$(seq 0 $((keys - 1)) | sed 's/^/k/' | paste -sd,)

# The settings pin the shape of the plan: one runtime filter per key, built from the right table.
# A small stack also limits the size of the environment, most of which is the client's options.
output=$(unset "${!CLICKHOUSE_CLIENT@}" "${!CLICKHOUSE_URL@}"; ulimit -s 256; ${CLICKHOUSE_LOCAL} 2>&1 <<EOF
CREATE TABLE q1 (a UInt64, ${columns}) ENGINE = MergeTree ORDER BY a;
CREATE TABLE q2 (${columns}) ENGINE = MergeTree ORDER BY k0;
INSERT INTO q1 (a) SELECT number FROM numbers(10);
INSERT INTO q2 (k0) SELECT number FROM numbers(10);
SELECT countIf(explain LIKE '%BuildRuntimeFilter%') = ${keys} AND countIf(explain LIKE '%Runtime filters:% RF${keys}(%') = 1
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT q1.a FROM q1 INNER JOIN q2 USING (${using})
    SETTINGS enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'parallel_hash',
        parallel_hash_join_threshold = 0, query_plan_join_swap_table = 0, enable_parallel_replicas = 0, use_statistics = 0,
        query_plan_optimize_join_order_limit = 0, query_plan_join_shard_by_pk_ranges = 0,
        query_plan_optimize_join_order_randomize = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1,
        allow_reorder_prewhere_conditions = 0);
EOF
)
exit_code=$?
if [[ ${exit_code} == 0 && ${output} == 1 ]]
then
    echo 'OK'
else
    echo "Exit code ${exit_code}"
    head -c 2000 <<< "${output}"
fi
