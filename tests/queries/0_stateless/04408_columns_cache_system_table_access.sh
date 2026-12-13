#!/usr/bin/env bash
# Test that system.columns_cache filters its rows by access rights, mirroring
# system.columns. A user without SHOW TABLES / SHOW COLUMNS on a table must not
# be able to learn its database, table, part, or column names or cached sizes
# from system.columns_cache once another query has warmed the cache.
# Tags: no-parallel, no-random-settings, no-random-merge-tree-settings, no-replicated-database

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_04408_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_columns_cache_acl"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE t_columns_cache_acl (id UInt64, secret String)
ENGINE = MergeTree
ORDER BY id
SETTINGS min_bytes_for_wide_part = 0
"

$CLICKHOUSE_CLIENT -q "INSERT INTO t_columns_cache_acl SELECT number, toString(number) FROM numbers(10000)"

# Warm the cache as a fully-privileged user. The query must read the columns
# (not just count()), otherwise nothing is deserialized into the cache.
$CLICKHOUSE_CLIENT -q "
SELECT sum(id), max(secret) FROM t_columns_cache_acl
SETTINGS use_columns_cache = 1,
         enable_writes_to_columns_cache = 1,
         enable_reads_from_columns_cache = 1
" > /dev/null

echo 'privileged sees entries:'
$CLICKHOUSE_CLIENT -q "
SELECT count() > 0 FROM system.columns_cache
WHERE database = currentDatabase() AND table = 't_columns_cache_acl'
"

# A user that may read system.columns_cache but has no privilege on the table
# must not see the table's cache entries.
$CLICKHOUSE_CLIENT -q "CREATE USER ${user}"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.columns_cache TO ${user}"

echo 'unprivileged sees entries:'
$CLICKHOUSE_CLIENT --user "${user}" -q "
SELECT count() FROM system.columns_cache
WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't_columns_cache_acl'
"

# Granting access to the table makes its entries visible again (SELECT implies SHOW).
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_columns_cache_acl TO ${user}"

echo 'after grant sees entries:'
$CLICKHOUSE_CLIENT --user "${user}" -q "
SELECT count() > 0 FROM system.columns_cache
WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't_columns_cache_acl'
"

# A column-scoped grant must expose only the granted column: the per-column
# SHOW COLUMNS check hides the entries of every other column of the table.
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.t_columns_cache_acl FROM ${user}"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.t_columns_cache_acl TO ${user}"

echo 'column-scoped grant sees columns:'
$CLICKHOUSE_CLIENT --user "${user}" -q "
SELECT arraySort(groupUniqArray(column)) FROM system.columns_cache
WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't_columns_cache_acl'
"

# A temporary table (database `_temporary_and_external_tables`, shared by all sessions) does not use the columns cache,
# so nobody sees entries of it, the owner included.
session="${CLICKHOUSE_DATABASE}_04408_victim"
function victim() { ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${session}$2" -d "$1"; }

victim "CREATE TEMPORARY TABLE tmp (id UInt64, secret String) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0"
victim "INSERT INTO tmp SELECT number, toString(number) FROM numbers(10000)"
victim "CREATE TEMPORARY TABLE tmp_file (id UInt64, secret String) ENGINE = File(Parquet)"
victim "INSERT INTO tmp_file SELECT number, toString(number) FROM numbers(10000)"
# A file is cached only once its modification time is 3 seconds old.
sleep 4
for t in tmp tmp_file; do
    victim "SELECT sum(id), max(secret) FROM ${t} SETTINGS use_columns_cache = 1, enable_writes_to_columns_cache = 1, enable_reads_from_columns_cache = 1" "&query_id=${CLICKHOUSE_DATABASE}_04408_${t}" > /dev/null
done
tables=$(victim "SELECT groupArray('_tmp_' || toString(uuid)) FROM system.tables WHERE is_temporary")

echo 'temporary table entries seen by another user, by default, by the owner:'
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM system.columns_cache WHERE database = '_temporary_and_external_tables' OR has(${tables}, table)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.columns_cache WHERE database = '_temporary_and_external_tables' OR has(${tables}, table)"
victim "SELECT count() FROM system.columns_cache WHERE database = '_temporary_and_external_tables' OR has(${tables}, table)"

# The query_log entry of an HTTP query is written after the response is sent.
for _ in {1..60}; do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    lookups=$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['ColumnsCacheHits'] + ProfileEvents['ColumnsCacheMisses'] > 0 FROM system.query_log WHERE current_database = currentDatabase() AND query_id IN ('${CLICKHOUSE_DATABASE}_04408_tmp', '${CLICKHOUSE_DATABASE}_04408_tmp_file') AND type = 'QueryFinish' ORDER BY query_id")
    [[ $(wc -l <<< "$lookups") == 2 ]] && break
    sleep 0.5
done
echo 'reads of the temporary tables look up the cache:'
echo "$lookups"

victim "DROP TEMPORARY TABLE tmp"
victim "DROP TEMPORARY TABLE tmp_file"

$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_columns_cache_acl"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP COLUMNS CACHE"
