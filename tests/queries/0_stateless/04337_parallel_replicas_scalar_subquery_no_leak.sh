#!/usr/bin/env bash
# Tags: no-parallel-replicas
# Tag no-parallel-replicas -- the test manages parallel replicas settings itself

# Regression test for "Duplicate announcement received for replica number 1"
# (parallel replicas coordinator). Found by the AST fuzzer.
#
# A scalar subquery must never use parallel replicas: evaluateScalarSubqueryIfNeeded
# disabled them only on the top node of the cloned subquery tree, so nested
# QueryNode/UnionNode children kept parallel replicas enabled. The scalar's plan was
# then built with parallel replicas during analysis, creating coordinator instances;
# when the same table was read twice in one local plan they announced on the same
# coordinator and tripped the duplicate-announcement assertion.
#
# We assert that evaluating a scalar subquery over a parallel-replicas table creates
# no coordinator (a top-level query over the same data still does, so parallel
# replicas keeps working). The coordinators are counted in the server logs each query sends to its client.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

trap 'rm -f "${CLICKHOUSE_TMP}/04337_${CLICKHOUSE_DATABASE}_"*.log' EXIT

${CLICKHOUSE_CLIENT} --query "
DROP TABLE IF EXISTS t_pr_scalar;
CREATE TABLE t_pr_scalar (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_pr_scalar SELECT number % 100, number FROM numbers(1000);
"

pr_settings="SETTINGS automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost'"

# Number of "Creating parallel replicas coordinator" lines in the server logs of query $1, run with
# $pr_settings and the extra settings $3. The logs come over the query's own connection, while
# system.text_log drops entries when the async logger's queue is full.
coordinators_for() {
    local query_id="04337_${CLICKHOUSE_DATABASE}_$2"
    local log_file="${CLICKHOUSE_TMP}/${query_id}.log"
    : > "${log_file}"
    ${CLICKHOUSE_CLIENT} --query_id "$query_id" --send_logs_level=debug --server_logs_file="${log_file}" \
        --query "$1 $pr_settings$3" >/dev/null 2>&1
    grep -c -F " {${query_id}} <Debug> ParallelReplicasReadingCoordinator: Creating parallel replicas coordinator" "${log_file}"
}

# Scalar subquery over a nested subquery -- before the fix the nested QueryNode kept
# parallel replicas enabled, so the scalar was planned with parallel replicas. Expect 0.
echo -n 'scalar over nested subquery, coordinators: '
coordinators_for "SELECT (SELECT count() FROM (SELECT a FROM t_pr_scalar))" nested

# Scalar subquery whose nested child is a UNION over the same table -- two same-table
# reads in one leaked plan share a coordinator and tripped the assertion. Expect 0.
echo -n 'scalar over nested union, coordinators: '
coordinators_for "SELECT (SELECT count() FROM (SELECT a FROM t_pr_scalar UNION ALL SELECT a FROM t_pr_scalar))" union

# Control: a top-level query over the same data still uses parallel replicas. Expect > 0.
# Pinned to the query-based implementation for now: a UNION whose branches read the same table
# is left local by the plan-based one on purpose (collectReadsToDistribute), because the coordinator
# drives every read of a shipped fragment and cannot tell duplicate announcements for one table
# apart - the very failure this test guards. Removing this pin requires a protocol / coordinator
# change rather than a local cleanup. The assertions above are not pinned and hold for both
# implementations.
echo -n 'top-level query uses parallel replicas: '
echo $(( $(coordinators_for "SELECT count() FROM (SELECT a FROM t_pr_scalar UNION ALL SELECT a FROM t_pr_scalar)" top ", parallel_replicas_plan_based = 0") > 0 ))

# The scalar subqueries must also still return correct results.
echo -n 'scalar results correct: '
${CLICKHOUSE_CLIENT} --query "
    SELECT
        (SELECT count() FROM (SELECT a FROM t_pr_scalar)) = 1000
        AND (SELECT count() FROM (SELECT a FROM t_pr_scalar UNION ALL SELECT a FROM t_pr_scalar)) = 2000
    $pr_settings"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_pr_scalar"
