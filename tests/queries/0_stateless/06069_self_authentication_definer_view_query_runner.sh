#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `sha256_password` requires SSL, which the fast test build lacks

# The body of a `SQL SECURITY DEFINER` materialized view does not carry the limits of the login credential,
# even when the definer is the logged-in account, so a `SQL SECURITY INVOKER` `QueryRunner` job inserted from it
# must not be authorized by `ALTER USER SELF AUTHENTICATION`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Unique per run, so that the rows read from the shared `system.query_log` are of this run only.
user="self_auth_definer_view_$(random_str 8)_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH sha256_password BY 'long', sha256_password BY 'short' VALID UNTIL '2099-01-01 00:00:00 UTC';
    GRANT ALTER USER SELF AUTHENTICATION TO $user;
    GRANT SELECT, INSERT, CREATE TABLE, CREATE VIEW ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON Memory, TABLE ENGINE ON QueryRunner TO $user;"

as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --password "$1" --async_insert 0 --query "$2" 2>&1 | grep -o "ACCESS_DENIED" | head -1
}

$CLICKHOUSE_CLIENT --user "$user" --password short --query "
    CREATE TABLE ${CLICKHOUSE_DATABASE}.src (x UInt8) ENGINE = Memory;
    CREATE TABLE ${CLICKHOUSE_DATABASE}.invoker_runner (query String, database String) ENGINE = QueryRunner
        SETTINGS mode = 'synchronous', threads = 1 SQL SECURITY INVOKER;
    CREATE MATERIALIZED VIEW ${CLICKHOUSE_DATABASE}.mv TO ${CLICKHOUSE_DATABASE}.invoker_runner
        DEFINER = CURRENT_USER SQL SECURITY DEFINER
        AS SELECT 'ALTER USER $user RESET AUTHENTICATION METHODS TO NEW' AS query, '${CLICKHOUSE_DATABASE}' AS database
        FROM ${CLICKHOUSE_DATABASE}.src;"

as_user short "INSERT INTO ${CLICKHOUSE_DATABASE}.src VALUES (1)"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT type, errorCodeToName(exception_code)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_internal AND client_name = 'ClickHouse QueryRunner'
        AND user = '$user' AND startsWith(query, 'ALTER USER $user RESET') AND type != 'QueryStart'
    ORDER BY event_time_microseconds"

$CLICKHOUSE_CLIENT --query "SELECT length(auth_type) FROM system.users WHERE name = '$user'"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE ${CLICKHOUSE_DATABASE}.mv;
    DROP TABLE ${CLICKHOUSE_DATABASE}.invoker_runner;
    DROP TABLE ${CLICKHOUSE_DATABASE}.src;
    DROP USER $user;"
