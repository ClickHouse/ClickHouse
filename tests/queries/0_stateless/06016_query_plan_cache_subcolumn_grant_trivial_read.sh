#!/usr/bin/env bash
# Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas
# Regression test: a query-plan-cache hit for a zero-column read (`SELECT count() FROM t`) must accept
# the same grants as planning does. Planning allows such a read when at least one column or a subcolumn
# with a grant on its exact name (``GRANT SELECT(`t.a`)``) is readable; the hit must not require a grant
# on a whole column.
# The plan cache is a single, server-wide cache inspected via SYSTEM DROP QUERY PLAN CACHE, and the
# test creates a global user, so it runs in isolation (see 04489 for the full rationale of the tags).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06016_${CLICKHOUSE_DATABASE}"
SETTINGS="--allow_experimental_query_plan_cache=1 --enable_query_plan_cache=1"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_subcol;
    CREATE TABLE t_subcol (t Tuple(a UInt64, b UInt64)) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t_subcol VALUES ((1, 2)), ((3, 4));

    DROP USER IF EXISTS $user;
    CREATE USER $user;
    REVOKE ALL ON *.* FROM $user;
    GRANT SELECT(\`t.a\`) ON ${CLICKHOUSE_DATABASE}.t_subcol TO $user;
"

COUNT_QUERY="SELECT count() FROM ${CLICKHOUSE_DATABASE}.t_subcol"

run_user()
{
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT --user="$user" $SETTINGS --query "$1" 2>&1
}

hits_of_last_run()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT ProfileEvents['QueryPlanCacheHits']
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND current_database = currentDatabase()
          AND user = '$user'
          AND query LIKE 'SELECT count() FROM%t_subcol%'
        ORDER BY event_time_microseconds DESC
        LIMIT 1"
}

$CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY PLAN CACHE"

echo "-- miss (only the subcolumn t.a is granted):"
run_user "$COUNT_QUERY"
echo "-- hits: $(hits_of_last_run)"

echo "-- hit must be allowed with the same grant:"
run_user "$COUNT_QUERY"
echo "-- hits: $(hits_of_last_run)"

echo "-- with the subcolumn grant revoked the hit must be denied:"
$CLICKHOUSE_CLIENT --query "REVOKE SELECT(\`t.a\`) ON ${CLICKHOUSE_DATABASE}.t_subcol FROM $user"
run_user "$COUNT_QUERY" | grep -Fo "ACCESS_DENIED" | uniq

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    DROP TABLE t_subcol;
"
