#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `sha256_password` requires SSL, which the fast test build lacks

# A `SQL SECURITY DEFINER` job of a `QueryRunner` table does not carry the limits of the login credential,
# so it must not be authorized by `ALTER USER SELF AUTHENTICATION`. A `SQL SECURITY INVOKER` job keeps them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Unique per run, so that the rows read from the shared `system.query_log` are of this run only.
user="self_auth_query_runner_$(random_str 8)_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH sha256_password BY 'long', sha256_password BY 'short' VALID UNTIL '2099-01-01 00:00:00 UTC';
    GRANT ALTER USER SELF AUTHENTICATION TO $user;
    GRANT CREATE TABLE, INSERT ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON QueryRunner TO $user;"

# An asynchronous insert does not carry the ID of the logged-in account, so its jobs are never self-service.
as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --password "$1" --async_insert 0 --query "$2" 2>&1 | grep -o "ACCESS_DENIED" | head -1
}

methods()
{
    $CLICKHOUSE_CLIENT --query "SELECT length(auth_type) FROM system.users WHERE name = '$user'"
}

job_outcome()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT type, errorCodeToName(exception_code)
        FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_internal AND client_name = 'ClickHouse QueryRunner'
            AND user = '$user' AND startsWith(query, '$1') AND type != 'QueryStart'
        ORDER BY event_time_microseconds"
}

as_user short "CREATE TABLE ${CLICKHOUSE_DATABASE}.definer_runner (query String, database String) ENGINE = QueryRunner
    SETTINGS mode = 'synchronous', threads = 1 DEFINER = CURRENT_USER SQL SECURITY DEFINER"
as_user short "CREATE TABLE ${CLICKHOUSE_DATABASE}.invoker_runner (query String, database String) ENGINE = QueryRunner
    SETTINGS mode = 'synchronous', threads = 1 SQL SECURITY INVOKER"

echo "-- the short-lived credential, directly"
as_user short "ALTER USER $user RESET AUTHENTICATION METHODS TO NEW"
methods

echo "-- the short-lived credential, through a DEFINER job"
as_user short "INSERT INTO ${CLICKHOUSE_DATABASE}.definer_runner VALUES ('ALTER USER $user RESET AUTHENTICATION METHODS TO NEW', '${CLICKHOUSE_DATABASE}')"
job_outcome "ALTER USER $user RESET"
methods

echo "-- the longest-lived credential, through an INVOKER job"
as_user long "INSERT INTO ${CLICKHOUSE_DATABASE}.invoker_runner VALUES ('ALTER USER $user ADD IDENTIFIED WITH sha256_password BY ''added''', '${CLICKHOUSE_DATABASE}')"
job_outcome "ALTER USER $user ADD"
methods

$CLICKHOUSE_CLIENT --query "DROP TABLE ${CLICKHOUSE_DATABASE}.definer_runner"
$CLICKHOUSE_CLIENT --query "DROP TABLE ${CLICKHOUSE_DATABASE}.invoker_runner"
$CLICKHOUSE_CLIENT --query "DROP USER $user"
