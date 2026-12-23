#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-ordinary-database: a `KeeperMap` table needs a UUID, and the test is about the renames in a database with UUIDs.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# The tables that use a path in Keeper keep their names there, and the `ALTER` grant on one of these names lets a user
# define a table with this path. A table writes the name that it has after a rename, and only a table that is loaded
# can do it. The tables of a database with `lazy_load_tables` are not loaded until they are used, so `RENAME TABLE`,
# `EXCHANGE TABLES` and `RENAME DATABASE` load the tables that keep their names in Keeper, and leave the others as they are.
# Otherwise the grant on the name that such a table had before would be a grant on this table.
# See `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
lazy_database="${CLICKHOUSE_DATABASE}_lazy"
renamed_database="${CLICKHOUSE_DATABASE}_lazy_renamed"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${lazy_database} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${renamed_database} SYNC"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The user defines a `KeeperMap` table and a replicated table with the paths. Prints the errors and the tables that are created.
function define_tables_with_paths()
{
    run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('$1') PRIMARY KEY key"
    run_as_user "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('$2', 'r2_{replica}') ORDER BY key"
    $CLICKHOUSE_CLIENT -q "
        SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'copy%' ORDER BY name;
        DROP TABLE IF EXISTS copy_map SYNC;
        DROP TABLE IF EXISTS copy_replicated SYNC;
    "
}

# The names of the tables that use the paths, as the tables have written them, with the place of the database.
function show_names_in_keeper()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT replaceOne(extract(value, 'database: ([^\n]+)'), currentDatabase(), 'default'), extract(value, 'table: ([^\n]+)')
        FROM system.zookeeper WHERE path = '/test_keeper_map$1/metadata/tables';
        SELECT replaceOne(extract(value, 'database: ([^\n]+)'), currentDatabase(), 'default'), extract(value, 'table: ([^\n]+)')
        FROM system.zookeeper WHERE path = '$2/replicas/r1_' || getMacro('replica') AND name = 'table_name';
    "
}

# The tables of the database become the ones that are not loaded yet.
function unload_tables()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE $1"
    $CLICKHOUSE_CLIENT -q "ATTACH DATABASE $1"
}

function show_engines()
{
    $CLICKHOUSE_CLIENT -q "SELECT name, engine FROM system.tables WHERE database = '$1' ORDER BY name"
}

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${lazy_database} ENGINE = Atomic SETTINGS lazy_load_tables = 1;

    CREATE TABLE ${lazy_database}.map (key String, secret String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key;
    CREATE TABLE ${lazy_database}.replicated (key String, secret String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/replicated', 'r1_{replica}') ORDER BY key;
    CREATE TABLE ${lazy_database}.plain (key String, secret String) ENGINE = MergeTree ORDER BY key;

    CREATE TABLE ${lazy_database}.swap_map (key String, secret String) ENGINE = KeeperMap('${map_path}/swap') PRIMARY KEY key;
    CREATE TABLE ${lazy_database}.swap_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/swap', 'r1_{replica}') ORDER BY key;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_replicated TO ${user};
    GRANT TABLE ENGINE ON KeeperMap, TABLE ENGINE ON ReplicatedMergeTree TO ${user};

    GRANT ALTER TABLE ON ${lazy_database}.* TO ${user};
"

echo "--- the tables are not loaded"
unload_tables "${lazy_database}"
show_engines "${lazy_database}"

echo "--- RENAME DATABASE: the tables that keep their names in Keeper are loaded and write the names"
$CLICKHOUSE_CLIENT -q "RENAME DATABASE ${lazy_database} TO ${renamed_database}"
show_engines "${renamed_database}"
show_names_in_keeper "${map_path}/map" "${path}/replicated"
show_names_in_keeper "${map_path}/swap" "${path}/swap"

echo "--- the grant on the tables of the database with the name that it had"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- the grant on the tables of the database with the name that it has now"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON ${renamed_database}.map, ALTER TABLE ON ${renamed_database}.replicated TO ${user}"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- RENAME TABLE: only the tables that are renamed are loaded"
unload_tables "${renamed_database}"
$CLICKHOUSE_CLIENT -q "
    RENAME TABLE ${renamed_database}.map TO ${renamed_database}.new_map,
        ${renamed_database}.replicated TO ${renamed_database}.new_replicated
"
show_engines "${renamed_database}"
show_names_in_keeper "${map_path}/map" "${path}/replicated"

echo "--- the grant on the names that the tables had"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- EXCHANGE TABLES: both tables are loaded, and the tables of the paths have the names without the grant"
unload_tables "${renamed_database}"
$CLICKHOUSE_CLIENT -q "
    GRANT ALTER TABLE ON ${renamed_database}.new_map, ALTER TABLE ON ${renamed_database}.new_replicated TO ${user};
    EXCHANGE TABLES ${renamed_database}.new_map AND ${renamed_database}.swap_map,
        ${renamed_database}.new_replicated AND ${renamed_database}.swap_replicated
"
show_engines "${renamed_database}"
show_names_in_keeper "${map_path}/map" "${path}/replicated"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- and the tables of the other paths have the names with the grant"
show_names_in_keeper "${map_path}/swap" "${path}/swap"
define_tables_with_paths "${map_path}/swap" "${path}/swap"
