#!/usr/bin/env bash

# The temporary tables of a session are not reachable from another session:
# neither through a database engine that takes the internal database of temporary tables as its source,
# nor by the internal name or by the UUID of a table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

owner_url="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}&session_timeout=600"
proxy="${CLICKHOUSE_DATABASE}_proxy"

# Runs a query in the session that owns the temporary table.
function owner()
{
    ${CLICKHOUSE_CURL} -sS "$owner_url" --data-binary "$1"
}

# In 26.10 the `Overlay` and `Cluster` database engines are experimental: enable them,
# so that a query is refused by the access check rather than by the experimental setting.
other_url="${CLICKHOUSE_URL}&enable_database_overlay=1&enable_database_cluster=1"

# Runs a query in another session. Prints the result, or the name of the error.
function other()
{
    ${CLICKHOUSE_CURL} -sS "${other_url}" --data-binary "$1" \
        | sed -E 's/^Code: [0-9]+\..*\(([A-Z_]+)\) \(version .*\)$/\1/'
}

# Runs a query in another session with the internal database as the current one.
function other_in_internal_database()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&database=_temporary_and_external_tables" --data-binary "$1" \
        | sed -E 's/^Code: [0-9]+\..*\(([A-Z_]+)\) \(version .*\)$/\1/'
}

owner "CREATE TEMPORARY TABLE secret (card_number String, cvv UInt16) ENGINE = Memory"
owner "INSERT INTO secret VALUES ('4111', 123)"

uuid=$(owner "SELECT uuid FROM system.tables WHERE is_temporary AND database = '' AND name = 'secret'")
internal_table="\`_tmp_${uuid}\`"
internal_name="\`_temporary_and_external_tables\`.${internal_table}"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE source (card_number String, cvv UInt16) ENGINE = Memory"

owner "CREATE TEMPORARY TABLE secret_merge_tree (k UInt64) ENGINE = MergeTree ORDER BY k"
owner "INSERT INTO secret_merge_tree VALUES (1)"
merge_tree_uuid=$(owner "SELECT uuid FROM system.tables WHERE is_temporary AND database = '' AND name = 'secret_merge_tree'")

echo "The internal database is not a source of a database engine"
other "CREATE DATABASE ${proxy} ENGINE = Overlay('_temporary_and_external_tables')"
other "CREATE DATABASE ${proxy} ENGINE = Overlay('${CLICKHOUSE_DATABASE}', '_temporary_and_external_tables')"
other "ATTACH DATABASE ${proxy} ENGINE = Overlay('_temporary_and_external_tables')"
other "CREATE DATABASE ${proxy} ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '_temporary_and_external_tables')"
other "CREATE DATABASE ${proxy} ENGINE = Cluster('test_shard_localhost', '_temporary_and_external_tables')"
other "SELECT count() FROM system.databases WHERE name = '${proxy}'"

echo "The table is not found by its internal name"
other "SHOW CREATE TABLE ${internal_name}"
other "EXISTS TABLE ${internal_name}"
other "DESCRIBE TABLE ${internal_name}"
other "SELECT * FROM ${internal_name}"

echo "The table is not found by its UUID"
other "CREATE MATERIALIZED VIEW mv TO ${internal_name} UUID '${uuid}' AS SELECT * FROM source"
other "CREATE MATERIALIZED VIEW mv TO ${internal_name} UUID '${uuid}' (card_number String, cvv UInt16) AS SELECT * FROM source"
other "EXISTS TABLE mv"
# A table function that takes a UUID. The error depends on where the table is refused.
other "SELECT count() FROM mergeTreeAnalyzeIndexesUUID('${merge_tree_uuid}', k = 1)" | grep -c -E '^(DATABASE_ACCESS_DENIED|UNKNOWN_TABLE)$'

echo "The internal database is not the current database"
other "USE _temporary_and_external_tables"
other "SHOW CREATE TABLE ${internal_table} SETTINGS database = '_temporary_and_external_tables'"
other_in_internal_database "SHOW CREATE TABLE ${internal_table}"
other_in_internal_database "CREATE MATERIALIZED VIEW ${CLICKHOUSE_DATABASE}.mv TO ${internal_table} UUID '${uuid}' AS SELECT * FROM ${CLICKHOUSE_DATABASE}.source"
other "EXISTS TABLE mv"

echo "The owner uses the table by its name"
owner "SELECT * FROM secret"
owner "DESCRIBE TABLE secret FORMAT TSV" | cut -f 1,2
owner "SHOW CREATE TEMPORARY TABLE secret FORMAT TSVRaw"
owner "EXISTS TEMPORARY TABLE secret"
owner "SHOW CREATE TABLE ${internal_name}" | grep -o -F -m 1 'DATABASE_ACCESS_DENIED'

owner "DROP TEMPORARY TABLE secret"
owner "DROP TEMPORARY TABLE secret_merge_tree"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS mv"
${CLICKHOUSE_CLIENT} --query "DROP TABLE source"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${proxy}"
