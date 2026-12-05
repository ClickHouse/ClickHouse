#!/usr/bin/env bash
# Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-old-analyzer, no-parallel-replicas
# The query plan cache key includes the current database, the user and the active roles: the same
# unqualified query text must not share a cached plan across any of them.
# The plan cache is a single, server-wide cache inspected via SYSTEM DROP QUERY PLAN CACHE, and the
# test creates global users and roles, so it runs in isolation (see 04489 for the full rationale of the tags).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db1="${CLICKHOUSE_DATABASE}"
db2="${CLICKHOUSE_DATABASE}_06017"
user1="user1_06017_${CLICKHOUSE_DATABASE}"
user2="user2_06017_${CLICKHOUSE_DATABASE}"
role1="role1_06017_${CLICKHOUSE_DATABASE}"
role2="role2_06017_${CLICKHOUSE_DATABASE}"
SETTINGS="--allow_experimental_query_plan_cache=1 --enable_query_plan_cache=1"
QUERY="SELECT sum(x) FROM t_key"

$CLICKHOUSE_CLIENT --query "
    DROP DATABASE IF EXISTS $db2;
    CREATE DATABASE $db2;
    CREATE TABLE $db1.t_key (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE $db2.t_key (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db1.t_key VALUES (1), (2);
    INSERT INTO $db2.t_key VALUES (100), (200);

    DROP USER IF EXISTS $user1, $user2;
    DROP ROLE IF EXISTS $role1, $role2;
    CREATE ROLE $role1, $role2;
    GRANT SELECT ON $db1.t_key TO $role1, $role2;
    CREATE USER $user1, $user2;
    REVOKE ALL ON *.* FROM $user1, $user2;
    GRANT SELECT ON $db1.t_key TO $user1, $user2;
    GRANT $role1, $role2 TO $user1;
    SET DEFAULT ROLE $role1 TO $user1;
"

# Runs the query with a unique `query_id` (with a bare client: `$CLICKHOUSE_CLIENT` already sets `--database`) and prints its result and the number of plan cache hits.
run()
{
    local query_id
    query_id="06017_$(random_str 10)"
    # shellcheck disable=SC2086
    echo "$($CLICKHOUSE_CLIENT_BINARY --host "$CLICKHOUSE_HOST" --port "$CLICKHOUSE_PORT_TCP" "$@" $SETTINGS --query_id="$query_id" --query "$QUERY" 2>&1)" \
        "hits: $($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS query_log;
            SELECT ProfileEvents['QueryPlanCacheHits'] FROM system.query_log
            WHERE type = 'QueryFinish' AND current_database IN ('$CLICKHOUSE_DATABASE', '$db2') AND query_id = '$query_id'")"
}

$CLICKHOUSE_CLIENT --query "SYSTEM DROP QUERY PLAN CACHE"

echo "-- current database"
run --database="$db1"
run --database="$db1"
run --database="$db2"
run --database="$db2"

echo "-- user"
run --database="$db1" --user="$user2"
run --database="$db1" --user="$user2"
run --database="$db1" --user="$user1"
run --database="$db1" --user="$user1"

echo "-- active roles"
$CLICKHOUSE_CLIENT --query "SET DEFAULT ROLE $role2 TO $user1"
run --database="$db1" --user="$user1"
run --database="$db1" --user="$user1"
$CLICKHOUSE_CLIENT --query "SET DEFAULT ROLE $role1 TO $user1"
run --database="$db1" --user="$user1"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user1, $user2;
    DROP ROLE IF EXISTS $role1, $role2;
    DROP DATABASE $db2;
    DROP TABLE $db1.t_key;
"
