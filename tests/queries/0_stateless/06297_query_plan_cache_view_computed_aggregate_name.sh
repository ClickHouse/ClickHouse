#!/usr/bin/env bash
# Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas, no-fasttest
# Regression: the name of an aggregate function checking access rights when it is created (`flameGraph`
# requires the `INTROSPECTION` grant) can be computed from other constants (`concat('flame', 'Graph')`)
# in an expression that the query plan cache checks only as an AST: the body of an expanded view, or an
# `ALIAS` column of a table read only through such a view. The call is folded into a constant, so a hit
# must not keep serving the value after the grant is revoked: such plans are not cached.
# The test inspects the server-wide query plan cache via the global `SYSTEM DROP QUERY PLAN CACHE` and
# exact `QueryPlanCacheHits` counts, and creates a global user (no-parallel). The cache only engages with
# the analyzer and is incompatible with parallel replicas. Introspection functions are not available in
# the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06297_${CLICKHOUSE_DATABASE}"
SETTINGS="--allow_experimental_query_plan_cache=1 --enable_query_plan_cache=1 --allow_introspection_functions=1"

$CLICKHOUSE_CLIENT --allow_introspection_functions=1 --query "
    DROP VIEW IF EXISTS v_alias_06297;
    DROP VIEW IF EXISTS v_body_06297;
    DROP TABLE IF EXISTS t_06297;
    CREATE TABLE t_06297
    (
        id UInt64,
        x UInt64 ALIAS length(arrayReduce(concat('flame', 'Graph'), [[toUInt64(1)]]))
    ) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t_06297 (id) VALUES (1);
    CREATE VIEW v_alias_06297 SQL SECURITY INVOKER AS SELECT x > 0 AS r FROM t_06297;
    CREATE VIEW v_body_06297 SQL SECURITY INVOKER AS SELECT notEmpty(arrayReduce(concat('flame', 'Graph'), [[id]])) AS r FROM t_06297;

    DROP USER IF EXISTS $user;
    CREATE USER $user;
    REVOKE ALL ON *.* FROM $user;
    GRANT SELECT ON t_06297 TO $user;
    GRANT SELECT ON v_alias_06297 TO $user;
    GRANT SELECT ON v_body_06297 TO $user;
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
    echo "-- hits (must be 0): $(hits_of_last_run "$3")"
    $CLICKHOUSE_CLIENT --query "REVOKE INTROSPECTION ON *.* FROM $user"
    run_user "$2"
}

check "ALIAS column of a table read through a view" \
    "SELECT /* q1 */ r FROM v_alias_06297" 'SELECT /* q1 */'

check "body of a view" \
    "SELECT /* q2 */ r FROM v_body_06297" 'SELECT /* q2 */'

$CLICKHOUSE_CLIENT --allow_introspection_functions=1 --query "
    DROP VIEW v_alias_06297;
    DROP VIEW v_body_06297;
    DROP TABLE t_06297;
    DROP USER $user;
"
