#!/usr/bin/env bash
# Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas, no-fasttest
# Regression: with `query_plan_cache_allow_scalar_subqueries`, a scalar subquery is folded into a
# constant (or a `__getScalar` call for an array) during analysis, and the eligibility walk of the
# enclosing query does not look into it. A subquery that creates `flameGraph` (it requires the
# `INTROSPECTION` grant) from a computed name, which no AST check can see, must make the plan
# uncacheable, otherwise a hit keeps serving the value after the grant was revoked.
# The query plan cache is a single, server-wide cache that this test inspects via the global
# `SYSTEM DROP QUERY PLAN CACHE` and exact `QueryPlanCacheHits` counts, and the test creates a global
# user (no-parallel). Whether a second run hits depends on the exact logical plan, which random
# settings perturb. The cache only engages with the analyzer and is incompatible with parallel
# replicas. Introspection functions are not available in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_05961_${CLICKHOUSE_DATABASE}"
SETTINGS="--allow_experimental_query_plan_cache=1 --enable_query_plan_cache=1 --query_plan_cache_allow_scalar_subqueries=1 --allow_introspection_functions=1"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_05961;
    CREATE TABLE t_05961 (id UInt64) ENGINE = Memory;
    INSERT INTO t_05961 VALUES (1);

    DROP USER IF EXISTS $user;
    CREATE USER $user;
    REVOKE ALL ON *.* FROM $user;
    GRANT SELECT ON t_05961 TO $user;
"

run_user()
{
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT --user="$user" $SETTINGS --query "$1" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|^[^ ]+$'
}

hits_of_last_run()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT ProfileEvents['QueryPlanCacheHits']
        FROM system.query_log
        WHERE current_database = currentDatabase()
          AND type = 'QueryFinish'
          AND query LIKE '$1%'
        ORDER BY event_time_microseconds DESC
        LIMIT 1"
}

# Warms the query $2 with the grant, repeats it, then revokes the grant and repeats it again.
check()
{
    echo "-- $1"
    $CLICKHOUSE_CLIENT --query "GRANT INTROSPECTION ON *.* TO $user"
    $CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY PLAN CACHE"
    run_user "$2"
    run_user "$2"
    echo "-- hits: $(hits_of_last_run "$3")"
    $CLICKHOUSE_CLIENT --query "REVOKE INTROSPECTION ON *.* FROM $user"
    run_user "$2"
}

# A scalar subquery without access checks is still cached.
check "a scalar subquery without access checks" \
    "SELECT /* q0 */ (SELECT arrayReduce(concat('s', 'um'), [toUInt64(1)]) FROM t_05961) FROM t_05961" 'SELECT /* q0 */'

check "a scalar subquery folded into a constant" \
    "SELECT /* q1 */ (SELECT length(arrayReduce(concat('flame', 'Graph'), [[toUInt64(1)]])) FROM t_05961) FROM t_05961" 'SELECT /* q1 */'

check "a scalar subquery returning an array" \
    "SELECT /* q2 */ notEmpty((SELECT arrayReduce(concat('flame', 'Graph'), [[toUInt64(1)]]) FROM t_05961)) FROM t_05961" 'SELECT /* q2 */'

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_05961;
    DROP USER $user;
"
