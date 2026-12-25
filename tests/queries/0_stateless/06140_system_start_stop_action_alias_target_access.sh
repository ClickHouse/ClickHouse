#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `Alias` table forwards the action lock of `SYSTEM START|STOP <action>` to its target, and an `Overlay` database
# returns `Alias` tables. As for the other operations on an alias, the action requires the privilege on the target too:
# a user with `SYSTEM MERGES` on the alias only must not stop or start the merges of the target.
# The user has privileges only on the objects of this test, so its server-wide `SYSTEM START|STOP MERGES`
# does not affect other tests.

user="user_06140_${CLICKHOUSE_DATABASE}"
src_db="${CLICKHOUSE_DATABASE}_src"
overlay_db="${CLICKHOUSE_DATABASE}_overlay"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${overlay_db}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${src_db}"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${src_db}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${src_db}.t (x UInt8) ENGINE = MergeTree ORDER BY x"
# An alias cannot be created on an existing alias, but it can be created before its target, which makes a chain.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE chained_alias_06140 ENGINE = Alias(${CLICKHOUSE_DATABASE}, alias_06140)"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE alias_06140 ENGINE = Alias(${src_db}, t)"
${CLICKHOUSE_CLIENT} --enable_database_overlay=1 --query "CREATE DATABASE ${overlay_db} ENGINE = Overlay(${src_db})"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.alias_06140 TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.chained_alias_06140 TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${overlay_db}.* TO ${user}"
# The user can see the target, as an `Overlay` database returns only the tables of its sources that the user can see.
${CLICKHOUSE_CLIENT} --query "GRANT SHOW TABLES ON ${src_db}.* TO ${user}"

# Runs the query as the user and prints its result and whether the merges of the target table run,
# then starts the merges of the target again.
function check()
{
    local result
    result=$(${CLICKHOUSE_CLIENT} --user "${user}" --query "$1" 2>&1 | grep -o -m1 -E 'Code: [0-9]+' || echo "ok")
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO ${src_db}.t VALUES (1)"
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO ${src_db}.t VALUES (2)"
    local merges
    merges=$(${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${src_db}.t FINAL" 2>&1 | grep -o -m1 -E 'Code: [0-9]+' || echo "ok")
    [[ "${merges}" == "ok" ]] && merges="run"
    [[ "${merges}" == "Code: 236" ]] && merges="stopped"
    echo "${result}, merges of the target: ${merges}"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES ${src_db}.t"
}

echo "-- the privilege on the alias only"
check "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.alias_06140"
check "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.chained_alias_06140"
check "SYSTEM STOP MERGES ${overlay_db}.t"
check "SYSTEM STOP MERGES"

echo "-- the privilege on the alias only, the merges of the target stopped by the administrator"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES ${src_db}.t"
check "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.alias_06140"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES ${src_db}.t"
check "SYSTEM START MERGES"

echo "-- the privilege on the target too"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${src_db}.t TO ${user}"
check "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.alias_06140"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES ${src_db}.t"
check "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.alias_06140"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${overlay_db}"
${CLICKHOUSE_CLIENT} --query "DROP TABLE chained_alias_06140"
${CLICKHOUSE_CLIENT} --query "DROP TABLE alias_06140"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${src_db}"
