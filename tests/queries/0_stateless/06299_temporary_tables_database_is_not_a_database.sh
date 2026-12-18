#!/usr/bin/env bash

# The internal database of temporary tables is not a database of the server:
# it has no name that a query can use, and nothing lists it or its tables.
# A temporary table is found by its name alone, from the session that owns it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

owner_url="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_TEST_UNIQUE_NAME}&session_timeout=600"
backup="${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Runs a query in the session that owns the temporary tables.
function owner()
{
    ${CLICKHOUSE_CURL} -sS "$owner_url$2" --data-binary "$1"
}

# Runs a query in another session. Prints the result, or the name of the error.
function other()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "$1" \
        | sed -E 's/^Code: [0-9]+\..*\(([A-Z_]+)\) \(version [^)]*\)$/\1/'
}

owner "CREATE TEMPORARY TABLE tmp_memory (x UInt64, s String, CONSTRAINT x_is_positive CHECK x > 0) ENGINE = Memory"
owner "CREATE TEMPORARY TABLE tmp_merge_tree (k UInt64, v String) ENGINE = MergeTree ORDER BY k"
owner "INSERT INTO tmp_memory VALUES (1, 'a'), (2, 'b')" "&async_insert=0"
owner "INSERT INTO tmp_merge_tree SELECT number, toString(number) FROM numbers(10)"
owner "ALTER TABLE tmp_merge_tree UPDATE v = 'x' WHERE k < 5 SETTINGS mutations_sync = 2"

uuid=$(owner "SELECT uuid FROM system.tables WHERE is_temporary AND database = '' AND name = 'tmp_merge_tree'")
internal_table="_tmp_${uuid}"

echo "The reserved name is not a database"
other "EXISTS DATABASE \`_temporary_and_external_tables\`"
other "SELECT count() FROM system.databases WHERE name = '_temporary_and_external_tables'"
other "SHOW TABLES FROM \`_temporary_and_external_tables\`"
other "SHOW CREATE DATABASE \`_temporary_and_external_tables\`"
other "USE \`_temporary_and_external_tables\`"
other "CREATE DATABASE \`_temporary_and_external_tables\`"
other "CREATE DATABASE IF NOT EXISTS \`_temporary_and_external_tables\`"
other "DROP DATABASE \`_temporary_and_external_tables\`"
other "CREATE TABLE \`_temporary_and_external_tables\`.t (x UInt8) ENGINE = Memory" | grep -c -E '^(UNKNOWN_DATABASE|DATABASE_ACCESS_DENIED)$'
other "EXISTS TABLE \`_temporary_and_external_tables\`.t"

echo "Nothing lists the temporary tables of another session"
for table in tables columns parts parts_columns mutations
do
    other "SELECT '${table}', count() FROM system.${table} WHERE table = '${internal_table}'"
done
other "SELECT count() FROM system.tables WHERE uuid = '${uuid}'"
other "SELECT count() FROM system.constraints WHERE name = 'x_is_positive'"
# A hint for a table name that does not exist is taken from the tables of all databases:
# the full error message must not name the temporary table, also for a name that is close to its internal name.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SELECT * FROM \`${internal_table}\`" | grep -c -F '_temporary_and_external_tables'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SELECT * FROM \`${internal_table%?}z\`" | grep -c -F "${internal_table}"

echo "A table function that takes a UUID does not find the temporary table of another session"
other "SELECT count() FROM mergeTreeAnalyzeIndexesUUID('${uuid}', k = 1)"

echo "The owner works with its temporary tables"
owner "SELECT name, database FROM system.tables WHERE is_temporary ORDER BY name"
owner "SELECT table, database FROM system.constraints WHERE name = 'x_is_positive'"
owner "ALTER TABLE tmp_memory ADD COLUMN y UInt8"
owner "ALTER TABLE tmp_merge_tree ADD COLUMN z UInt8"
owner "OPTIMIZE TABLE tmp_merge_tree FINAL"
owner "SELECT count(), countIf(v = 'x'), sum(z) FROM tmp_merge_tree"
owner "SHOW CREATE TEMPORARY TABLE tmp_memory FORMAT TSVRaw"
owner "DESCRIBE TABLE tmp_merge_tree FORMAT TSV" | cut -f 1,2
owner "EXISTS TEMPORARY TABLE tmp_merge_tree"

echo "An asynchronous insert is flushed outside of the session"
owner "INSERT INTO tmp_memory (x, s) VALUES (3, 'c')" "&async_insert=1&wait_for_async_insert=1"
owner "SELECT count(), sum(x) FROM tmp_memory"

echo "Backup and restore"
owner "BACKUP TEMPORARY TABLE tmp_memory TO Memory('${backup}') FORMAT Null"
owner "TRUNCATE TABLE tmp_memory"
owner "RESTORE TEMPORARY TABLE tmp_memory FROM Memory('${backup}') SETTINGS allow_non_empty_tables = 1 FORMAT Null"
owner "SELECT count(), sum(x) FROM tmp_memory"

owner "DROP TEMPORARY TABLE tmp_memory"
owner "DROP TEMPORARY TABLE tmp_merge_tree"
owner "SELECT count() FROM system.tables WHERE is_temporary"
