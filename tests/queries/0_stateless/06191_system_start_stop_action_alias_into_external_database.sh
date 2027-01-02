#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# Tag justification:
#   no-fasttest: needs the PostgreSQL database engine, which is built only with libpqxx.
#   no-parallel: the `Alias` table resolves into a database at an unreachable host, so a concurrent server-wide
#     `SYSTEM START|STOP <action>` would contact it.
# Tag no-random-detach: the `ATTACH` of a table in a `PostgreSQL` database connects to an unreachable server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `SYSTEM START|STOP <action>` must not look up the target of an `Alias` in an external database: such a table holds
# no action lock, and the lookup contacts its server. With an unreachable server the whole command failed.
# The user has privileges only on the objects of this test, so its server-wide commands do not affect other tests.

# The server-wide commands also list the `PostgreSQL` database, which logs the tolerated connection failure at Warning.
CLICKHOUSE_CLIENT_QUIET=$(echo "${CLICKHOUSE_CLIENT}" | sed "s/--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=fatal/g")

user="user_${CLICKHOUSE_DATABASE}"
pg_db="${CLICKHOUSE_DATABASE}_pg"
overlay_db="${CLICKHOUSE_DATABASE}_overlay"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${overlay_db}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE IF EXISTS ${pg_db}"

# An alias can be created before its target.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE alias_remote ENGINE = Alias(${pg_db}, secret)"
${CLICKHOUSE_CLIENT_QUIET} --postgresql_connection_attempt_timeout=1 --postgresql_connection_pool_retries=1 --query \
    "CREATE DATABASE ${pg_db} ENGINE = PostgreSQL('127.0.0.1:1', 'fake_db', 'user', 'password')"

# Controls: an alias into a local table and an alias into an `Overlay` database over it.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE mt (x UInt8) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE alias_local ENGINE = Alias(${CLICKHOUSE_DATABASE}, mt)"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE alias_overlay ENGINE = Alias(${overlay_db}, mt)"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${overlay_db} ENGINE = Overlay(${CLICKHOUSE_DATABASE})"

${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.alias_remote TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${pg_db}.* TO ${user}"

# Runs the query as the user and prints its result.
function check()
{
    local result
    result=$(${CLICKHOUSE_CLIENT_QUIET} --user "${user}" --query "$1" 2>&1 | grep -o -m1 -E 'Code: [0-9]+' || echo "ok")
    echo "$1: ${result}"
}

# Prints whether the merges of `mt` run.
function merges()
{
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO mt VALUES (1)"
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO mt VALUES (2)"
    local result
    result=$(${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE mt FINAL" 2>&1 | grep -o -m1 -E 'Code: [0-9]+' || echo "ok")
    [[ "${result}" == "ok" ]] && result="run"
    [[ "${result}" == "Code: 236" ]] && result="stopped"
    echo "merges of mt: ${result}"
}

echo "-- an alias into an external database"
check "SYSTEM STOP MERGES"
check "SYSTEM START MERGES"
check "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.alias_remote"
check "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.alias_remote"

for alias in alias_local alias_overlay
do
    echo "-- ${alias} forwards the lock to mt"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES ${alias}"
    merges
    ${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES ${alias}"
    merges
done

echo "-- an alias with an empty target database"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE alias_empty ENGINE = Alias('', 'nonexistent')"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES alias_empty"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES alias_empty"
${CLICKHOUSE_CLIENT} --query "SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'alias_empty'"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${overlay_db}"
${CLICKHOUSE_CLIENT_QUIET} --query "DROP DATABASE ${pg_db}"
${CLICKHOUSE_CLIENT} --query "DROP TABLE alias_empty"
${CLICKHOUSE_CLIENT} --query "DROP TABLE alias_remote"
${CLICKHOUSE_CLIENT} --query "DROP TABLE alias_overlay"
${CLICKHOUSE_CLIENT} --query "DROP TABLE alias_local"
${CLICKHOUSE_CLIENT} --query "DROP TABLE mt"
