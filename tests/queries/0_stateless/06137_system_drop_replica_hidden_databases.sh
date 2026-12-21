#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# Tag justification:
#   zookeeper, no-fasttest: creates a `Replicated` database.
#   no-parallel: required by the style check for every test with `SYSTEM DROP`, although here every query is denied or skips everything.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server-wide form of `SYSTEM DROP REPLICA` is denied unless the user has the privilege on every database it affects.
# The denial must not disclose the names of databases the user cannot see in `SHOW DATABASES`,
# while the databases are still named when the user can see all of them.
# The server-wide form of `SYSTEM DROP DATABASE REPLICA` skips the databases without the privilege, with a log line about
# each of them. The server sends these log lines to the client with `send_logs_level`, so they must not name
# the databases the user cannot see.
# The user has no privilege for these commands here, so they do not drop anything.

CLICKHOUSE_CLIENT_WITH_LOGS=${CLICKHOUSE_CLIENT//--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=information}

user="user_06137_${CLICKHOUSE_DATABASE}"
atomic_db="atomic_06137_${CLICKHOUSE_DATABASE}"
replicated_db="replicated_06137_${CLICKHOUSE_DATABASE}"
replica="non_existing_replica_06137"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${atomic_db}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${replicated_db}"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${atomic_db} ENGINE = Atomic"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${replicated_db} ENGINE = Replicated('/test/${CLICKHOUSE_DATABASE}/replicated_06137', 's1', 'r1')"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"

# Prints the error code, the kind of the denial and which of the two databases the error message names.
function check()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${user}" --query "$1" 2>&1)
    local kind="other"
    grep -q -F "Not enough permissions to drop these databases" <<< "${output}" && kind="list of databases"
    grep -q -F "necessary to have the grant SYSTEM DROP REPLICA ON *.*" <<< "${output}" && kind="global grant"
    local named=""
    grep -q -F "${atomic_db}" <<< "${output}" && named+=" atomic"
    grep -q -F "${replicated_db}" <<< "${output}" && named+=" replicated"
    echo "$(grep -o -m1 -E 'Code: [0-9]+' <<< "${output}" || echo "ok"), ${kind}, named:${named}"
}

# Prints the error code and whether the output, with the log lines of the server, names the Replicated database.
function check_logs()
{
    local output
    output=$(${CLICKHOUSE_CLIENT_WITH_LOGS} --user "${user}" --query "$1" 2>&1)
    local named=""
    grep -q -F "${replicated_db}" <<< "${output}" && named+=" replicated"
    echo "$(grep -o -m1 -E 'Code: [0-9]+' <<< "${output}" || echo "ok"), named:${named}"
}

echo "-- no privileges: the databases are hidden, and the denial does not name them"
${CLICKHOUSE_CLIENT} --user "${user}" --query "SELECT count() FROM system.databases WHERE name IN ('${atomic_db}', '${replicated_db}')"
check "SYSTEM DROP REPLICA '${replica}'"

echo "-- only the Atomic database is visible: neither the denial nor the skip log names the hidden Replicated database"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW DATABASES ON ${atomic_db}.* TO ${user}"
check "SYSTEM DROP REPLICA '${replica}'"
check_logs "SYSTEM DROP DATABASE REPLICA '${replica}'"

echo "-- all databases are visible: the denial names the databases without the privilege"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW DATABASES ON *.* TO ${user}"
check "SYSTEM DROP REPLICA '${replica}'"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${atomic_db}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${replicated_db}"
