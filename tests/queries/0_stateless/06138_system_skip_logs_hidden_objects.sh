#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# Tag zookeeper, no-fasttest: creates a `ReplicatedMergeTree` table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `SYSTEM START MERGES` without a table and `SYSTEM RESTART REPLICAS` go over every database and table on the server
# and skip the ones the user has no privilege for, with a log line about each skipped one.
# The server sends these log lines to the client with `send_logs_level`, so they must not name the databases and tables
# the user cannot see (`SHOW DATABASES`, `SHOW TABLES`), while the visible ones are still named.
# The user has no privilege for these commands here, so they do nothing and the test can run in parallel.

CLICKHOUSE_CLIENT_WITH_LOGS=${CLICKHOUSE_CLIENT//--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=information}

user="user_06138_${CLICKHOUSE_DATABASE}"
db="db_06138_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db}"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${db} ENGINE = Atomic"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${db}.mt_06138 (x UInt8) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${db}.rmt_06138 (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_06138', 'r1') ORDER BY x"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"

# Prints the result of the query and which of the database and its tables the log lines name.
# The exit code decides the result: the log lines can carry the error codes that other databases log.
function check()
{
    local output status
    if output=$(${CLICKHOUSE_CLIENT_WITH_LOGS} --user "${user}" --query "$1" 2>&1); then
        status="ok"
    else
        status=$(grep -o -m1 -E '^Code: [0-9]+' <<< "${output}" || echo "error")
    fi
    local named=""
    grep -q -E "skipping ${db}\$" <<< "${output}" && named+=" db"
    grep -q -F "skipping ${db}.mt_06138" <<< "${output}" && named+=" mt"
    grep -q -F "skipping ${db}.rmt_06138" <<< "${output}" && named+=" rmt"
    echo "${status}, named:${named}"
}

echo "-- no privileges: the database and the tables are hidden and not named"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT count() FROM system.databases WHERE name = '${db}'"
check "SYSTEM START MERGES"
check "SYSTEM RESTART REPLICAS"

echo "-- SHOW DATABASES on the database: the database is named, the tables are hidden and not named"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW DATABASES ON ${db}.* TO ${user}"
check "SYSTEM START MERGES"
check "SYSTEM RESTART REPLICAS"

echo "-- SHOW TABLES on one table: only this table is named, the database is named without SHOW TABLES on all of it"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW TABLES ON ${db}.rmt_06138 TO ${user}"
check "SYSTEM START MERGES"
check "SYSTEM RESTART REPLICAS"

echo "-- SHOW TABLES on the database: the tables are named"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW TABLES ON ${db}.* TO ${user}"
check "SYSTEM START MERGES"
check "SYSTEM RESTART REPLICAS"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${db}"
