#!/usr/bin/env bash
# Tags: zookeeper

# The files of a `KDB` table are in a directory of one server, and nothing replicates them. So a `Replicated` database
# does not take such a table if `database_replicated_allow_only_replicated_engine` is set: with a list of columns
# or without it, and created with `AS kdb(...)`. It is told before the files are looked at.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
DB="${CLICKHOUSE_DATABASE}_replicated"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') SELECT number::Int64 AS x FROM numbers(3);
    CREATE DATABASE $DB ENGINE = Replicated('/clickhouse/databases/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$DB', '{shard}', '{replica}');
"

$CLICKHOUSE_CLIENT --enable_kdb 1 --distributed_ddl_output_mode none -q "
    SELECT '--- With the setting';
    SET database_replicated_allow_only_replicated_engine = 1;
    CREATE TABLE $DB.with_columns (x Int64) ENGINE = KDB('$DIR/db', 't'); -- { serverError UNKNOWN_STORAGE }
    CREATE TABLE $DB.without_columns ENGINE = KDB('$DIR/db', 't'); -- { serverError UNKNOWN_STORAGE }
    CREATE TABLE $DB.as_function AS kdb('$DIR/db', 't'); -- { serverError UNKNOWN_STORAGE }
    CREATE TABLE $DB.as_function_with_columns (x Int64) AS kdb('$DIR/db', 't'); -- { serverError UNKNOWN_STORAGE }
    -- There are no files here, and it is not what the queries tell.
    CREATE TABLE $DB.no_files ENGINE = KDB('$DIR/nothing', 't'); -- { serverError UNKNOWN_STORAGE }
    CREATE TABLE $DB.no_files AS kdb('$DIR/nothing', 't'); -- { serverError UNKNOWN_STORAGE }
    SELECT count() FROM system.tables WHERE database = '$DB';
    -- The table function in a query is not a table of a database.
    SELECT sum(x) FROM kdb('$DIR/db', 't');

    SELECT '--- Without the setting';
    SET database_replicated_allow_only_replicated_engine = 0;
    CREATE TABLE $DB.with_columns (x Int64) ENGINE = KDB('$DIR/db', 't');
    CREATE TABLE $DB.as_function AS kdb('$DIR/db', 't');
    SELECT sum(x) FROM $DB.with_columns;
    SELECT sum(x) FROM $DB.as_function;
"

echo "--- What the query tells"
$CLICKHOUSE_CLIENT --enable_kdb 1 --distributed_ddl_output_mode none --database_replicated_allow_only_replicated_engine 1 \
    -q "CREATE TABLE $DB.refused (x Int64) ENGINE = KDB('$DIR/db', 't')" 2>&1 \
    | grep -o -m 1 "Only tables with a replicated engine or tables which do not store their own data on disk are allowed in a Replicated database"

$CLICKHOUSE_CLIENT -q "DROP DATABASE $DB"
rm -rf "$DIR"
