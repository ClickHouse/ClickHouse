#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: `DETACH DATABASE` / `ATTACH DATABASE` of an `Atomic` database with the `lazy_load_tables` setting.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `Alias` table forwards the action lock of `SYSTEM STOP <action>` to its target, so the action requires the privilege
# on the target too. In a database with `lazy_load_tables = 1`, a table that is not loaded yet is a `StorageTableProxy`,
# also when it is an `Alias`, directly or as the next table of a chain of aliases. A user with `SYSTEM MERGES` on the aliases
# only must not stop the merges of the target through such an alias either, nor start the merges that were stopped through
# a chain whose next table is not loaded any more.
# The user has privileges only on the objects of this test, so its server-wide `SYSTEM STOP MERGES` does not affect other tests.

user="user_06299_${CLICKHOUSE_DATABASE}"
lazy_db="${CLICKHOUSE_DATABASE}_lazy"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${lazy_db}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_06299 (x UInt8) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${lazy_db} ENGINE = Atomic SETTINGS lazy_load_tables = 1"
# An alias cannot be created on an existing alias, but it can be created before its target, which makes a chain.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE chained_alias_06299 ENGINE = Alias(${lazy_db}, alias_06299)"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${lazy_db}.alias_06299 ENGINE = Alias(${CLICKHOUSE_DATABASE}, t_06299)"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${user} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${lazy_db}.alias_06299 TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.chained_alias_06299 TO ${user}"

# Re-attaches the database, so that the alias in it is not loaded, and prints its engine, which shows that.
function reattach()
{
    ${CLICKHOUSE_CLIENT} --query "DETACH DATABASE ${lazy_db}"
    ${CLICKHOUSE_CLIENT} --query "ATTACH DATABASE ${lazy_db}"
    ${CLICKHOUSE_CLIENT} --query "SELECT engine FROM system.tables WHERE database = '${lazy_db}' AND name = 'alias_06299'"
}

# Runs the query as the user and prints its result and whether the merges of the target table run,
# then starts the merges again, also through the aliases, which hold their own action locks.
function check()
{
    local result
    result=$(${CLICKHOUSE_CLIENT} --user "${user}" --query "$1" 2>&1 | grep -o -m1 -E 'Code: [0-9]+' || echo "ok")
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO t_06299 VALUES (1)"
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO t_06299 VALUES (2)"
    local merges
    merges=$(${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE t_06299 FINAL" 2>&1 | grep -o -m1 -E 'Code: [0-9]+' || echo "ok")
    [[ "${merges}" == "ok" ]] && merges="run"
    [[ "${merges}" == "Code: 236" ]] && merges="stopped"
    echo "${result}, merges of the target: ${merges}"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_06299"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES ${lazy_db}.alias_06299"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES chained_alias_06299"
}

echo "-- the privilege on the aliases only, the alias in the database with lazy_load_tables is not loaded"
reattach
check "SYSTEM STOP MERGES ${lazy_db}.alias_06299"
reattach
check "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.chained_alias_06299"
reattach
check "SYSTEM STOP MERGES"

echo "-- the merges are stopped through the chain of aliases, then the next table of the chain is not loaded"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES chained_alias_06299"
reattach
check "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.chained_alias_06299"

echo "-- the privilege on the target too"
${CLICKHOUSE_CLIENT} --query "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.t_06299 TO ${user}"
reattach
check "SYSTEM STOP MERGES ${lazy_db}.alias_06299"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${lazy_db}"
${CLICKHOUSE_CLIENT} --query "DROP TABLE chained_alias_06299"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_06299"
