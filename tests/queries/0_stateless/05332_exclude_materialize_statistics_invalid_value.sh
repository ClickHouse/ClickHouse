#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# An invalid value of exclude_materialize_statistics_on_insert or exclude_materialize_statistics_on_merge is
# rejected when it is set, wherever it is set, with an error that names the setting.
#
# A full-definition ATTACH states its settings itself, so it checks exclude_materialize_statistics_on_merge the
# way CREATE does. An `Atomic` database only takes such a definition together with the UUID of the table.

PROFILE="p_${CLICKHOUSE_TEST_UNIQUE_NAME}"

HINT="Separate the names with commas and write a name with special characters in backquotes"
A_B="Cannot parse 'a b' as a comma-separated list of column names: unexpected 'b' at position 3. ${HINT}"
A_B_ON_MERGE="${A_B}: while setting 'exclude_materialize_statistics_on_merge' to value 'a b'"
A_B_ON_INSERT="${A_B}: while setting 'exclude_materialize_statistics_on_insert' to value 'a b'"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_exclude_stats (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS auto_statistics_types = 'basic', exclude_materialize_statistics_on_merge = 'a b';
" 2>&1 | grep -om1 "${A_B_ON_MERGE}"

$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE t_exclude_stats UUID '$(${CLICKHOUSE_CLIENT} -q 'SELECT generateUUIDv4()')'
    (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS auto_statistics_types = 'basic', exclude_materialize_statistics_on_merge = 'n.1';
" 2>&1 | grep -om1 "Cannot parse 'n.1' as a comma-separated list of column names: unexpected '1' at position 3. ${HINT}: while setting 'exclude_materialize_statistics_on_merge' to value 'n.1'"

# A valid value is attached. The server warns about a full definition, so its log is left out.
$CLICKHOUSE_CLIENT --send_logs_level=error -q "
    ATTACH TABLE t_exclude_stats UUID '$(${CLICKHOUSE_CLIENT} -q 'SELECT generateUUIDv4()')'
    (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS auto_statistics_types = 'basic', exclude_materialize_statistics_on_merge = 'b';
    SELECT extract(engine_full, 'exclude_materialize_statistics_on_merge = [^,]+')
    FROM system.tables WHERE database = currentDatabase() AND name = 't_exclude_stats';
"

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE t_exclude_stats MODIFY SETTING exclude_materialize_statistics_on_merge = '\'\'';
" 2>&1 | grep -om1 "Cannot parse '\\\\'\\\\'' as a comma-separated list of column names: a column name cannot be empty: while setting 'exclude_materialize_statistics_on_merge' to value '\\\\'\\\\''"

# The value in the merge_tree section of the configuration, given here on the command line of clickhouse-local,
# is checked when the configuration is loaded.
$CLICKHOUSE_LOCAL -q "SELECT 1" -- --merge_tree.exclude_materialize_statistics_on_merge='a b' 2>&1 | grep -om1 "${A_B_ON_MERGE}"

# The client checks the SETTINGS clause of a query before it sends the query, also when the INSERT would not
# build statistics.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO t_exclude_stats SETTINGS materialize_statistics_on_insert = 1, exclude_materialize_statistics_on_insert = 'a,' VALUES (1, 1);
" 2>&1 | grep -om1 "Cannot parse 'a,' as a comma-separated list of column names: unexpected end of string at position 3. ${HINT}: while setting 'exclude_materialize_statistics_on_insert' to value 'a,'"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO t_exclude_stats SETTINGS materialize_statistics_on_insert = 0, exclude_materialize_statistics_on_insert = 'a b' VALUES (1, 1);
" 2>&1 | grep -om1 "${A_B_ON_INSERT}"

# The server checks SET, and a settings profile.
$CLICKHOUSE_CLIENT -q "
    SET exclude_materialize_statistics_on_insert = 'a b';
" 2>&1 | grep -om1 "${A_B_ON_INSERT}"

$CLICKHOUSE_CLIENT -q "
    CREATE SETTINGS PROFILE ${PROFILE} SETTINGS exclude_materialize_statistics_on_insert = 'a b';
" 2>&1 | grep -om1 "${A_B_ON_INSERT}"
$CLICKHOUSE_CLIENT -q "SELECT 'Profiles created with an invalid list', count() FROM system.settings_profiles WHERE name = '${PROFILE}'"
$CLICKHOUSE_CLIENT -q "DROP SETTINGS PROFILE IF EXISTS ${PROFILE}"

# The server checks a value that no client checked before, sent over HTTP: as a parameter of the request, and in the
# SETTINGS clause of an asynchronous INSERT that is not waited for. Each INSERT is rejected before it writes anything:
# neither the table without statistics it inserts into, nor the table with statistics that a materialized view writes
# to gets a row.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_exclude_stats_src (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS auto_statistics_types = '';
    CREATE MATERIALIZED VIEW t_exclude_stats_mv TO t_exclude_stats AS SELECT a, b FROM t_exclude_stats_src;
"
URL_WITH_LIST="${CLICKHOUSE_URL}&materialize_statistics_on_insert=1&exclude_materialize_statistics_on_insert=a%20b"
${CLICKHOUSE_CURL} -sS "${URL_WITH_LIST}" -d "INSERT INTO t_exclude_stats_src VALUES (1, 1)" | grep -om1 "${A_B_ON_INSERT}"

ASYNC_INSERT="INSERT INTO t_exclude_stats_src
    SETTINGS async_insert = 1, wait_for_async_insert = 0, exclude_materialize_statistics_on_insert = 'a b' VALUES (1, 1)"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "${ASYNC_INSERT}" | grep -om1 "${A_B_ON_INSERT}"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH ASYNC INSERT QUEUE t_exclude_stats_src;
    SELECT count() FROM t_exclude_stats_src;
    SELECT count() FROM t_exclude_stats;
    DROP VIEW t_exclude_stats_mv;
    DROP TABLE t_exclude_stats_src;
    DROP TABLE t_exclude_stats;
"
