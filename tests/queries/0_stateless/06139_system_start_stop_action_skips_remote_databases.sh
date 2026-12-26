#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# Tag justification:
#   no-fasttest: needs libpq and libmysql, which are not built in fast test.
#   no-parallel: the databases created here point at an unreachable host, so a concurrent scan
#     of all databases in another test would connect there too.
# Tag no-random-detach: the `ATTACH` of a table in a `PostgreSQL` database connects to an unreachable server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `SYSTEM START|STOP <action>` and `SYSTEM CANCEL ALL BACKGROUND` go over the tables of every database on the server.
# The tables of remote databases (`PostgreSQL`, `MySQL`) have no background actions, and listing them, directly
# or through an `Overlay` database, connects to the remote server: with an unreachable server this failed the query
# and reported the address of the server, also to a user who cannot see the database.
# The same holds for `SYSTEM START|STOP <action>` on an `Alias` whose target is in such a database, for a user without
# the privilege on the target: the target must not be looked up, and the denial must not name it.
# Port 1 never listens, so the connections are refused instantly.

CLICKHOUSE_CLIENT_WITH_LOGS=${CLICKHOUSE_CLIENT//--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=information}
CLICKHOUSE_CLIENT_QUIET=${CLICKHOUSE_CLIENT//--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=fatal}

user="user_06139_${CLICKHOUSE_DATABASE}"
pg_db="${CLICKHOUSE_DATABASE}_pg"
mysql_db="${CLICKHOUSE_DATABASE}_mysql"
overlay_db="${CLICKHOUSE_DATABASE}_overlay"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE IF EXISTS ${overlay_db}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE IF EXISTS ${pg_db}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE IF EXISTS ${mysql_db}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE mt_06139 (x UInt8) ENGINE = MergeTree ORDER BY x"
# Before its target: creating an `Alias` looks up an existing target, which would connect.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE alias_06139 ENGINE = Alias(${pg_db}, secret)"
# The PostgreSQL database engine does not connect at CREATE time, and MySQL tolerates the failure on ATTACH.
${CLICKHOUSE_CLIENT_QUIET} --query "CREATE DATABASE ${pg_db} ENGINE = PostgreSQL('127.0.0.1:1', 'fake_db', 'user', 'password')"
${CLICKHOUSE_CLIENT_QUIET} --query "ATTACH DATABASE ${mysql_db} ENGINE = MySQL('127.0.0.1:1', 'fake_db', 'user', 'password') SETTINGS connect_timeout = 1, connection_max_tries = 1"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${overlay_db} ENGINE = Overlay(${mysql_db}, ${pg_db})"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"

# Prints the error code, whether the output mentions the remote server or the `PostgreSQL` database,
# and whether the log names the local table.
function check()
{
    local output
    output=$(${CLICKHOUSE_CLIENT_WITH_LOGS} --user "${user}" --query "$1" 2>&1)
    local remote="no"
    grep -q -E '127\.0\.0\.1:1([^0-9]|$)' <<< "${output}" && remote="yes"
    local remote_db="no"
    grep -q -F "${pg_db}" <<< "${output}" && remote_db="yes"
    local local_table="no"
    grep -q -F "skipping ${CLICKHOUSE_DATABASE}.mt_06139" <<< "${output}" && local_table="yes"
    echo "$(grep -o -m1 -E 'Code: [0-9]+' <<< "${output}" || echo "ok"), remote server mentioned: ${remote}, remote database named: ${remote_db}, local table named: ${local_table}"
}

echo "-- no privileges"
check "SYSTEM START MERGES"
check "SYSTEM CANCEL ALL BACKGROUND"

echo "-- SHOW TABLES on the local database: its table is still visited and named"
${CLICKHOUSE_CLIENT} --query "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.* TO ${user}"
check "SYSTEM START MERGES"

echo "-- SYSTEM MERGES on an Alias of a PostgreSQL table only: denied without looking up the target"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.alias_06139 TO ${user}"
check "SYSTEM STOP MERGES alias_06139"
check "SYSTEM START MERGES alias_06139"
check "SYSTEM START MERGES"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${overlay_db}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE ${pg_db}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE ${mysql_db}"
# After its target is gone, so that dropping it cannot look the target up.
${CLICKHOUSE_CLIENT} --query "DROP TABLE alias_06139"
${CLICKHOUSE_CLIENT} --query "DROP TABLE mt_06139"
