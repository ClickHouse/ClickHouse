#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-ordinary-database: a `KeeperMap` table needs a UUID, and the test is about the renames in a database with UUIDs.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# The tables that use a path in Keeper keep their names there: a replica of a replicated table in its node `table_name`,
# and a `KeeperMap` table in the node that it registers itself with. The `ALTER` grant on one of these names lets a user
# define a table with this path. So the names have to be the ones that the tables have now: after `RENAME TABLE`,
# `EXCHANGE TABLES` and `RENAME DATABASE` the grant on the name that a table had before is not a grant on this table.
# An object of another kind that a version without these names has created is known by the nodes inside its path.
# See `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
other_database="${CLICKHOUSE_DATABASE}_other"
renamed_database="${CLICKHOUSE_DATABASE}_renamed"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${other_database} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${renamed_database} SYNC"
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '/test_keeper_map${map_path}/legacy_database'" 2>/dev/null
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '/test_keeper_map${map_path}/legacy_table'" 2>/dev/null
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

# The names of the tables that use the paths, as the tables have written them.
function show_names_in_keeper()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT extract(value, 'table: ([^\n]+)') FROM system.zookeeper WHERE path = '/test_keeper_map$1/metadata/tables';
        SELECT extract(value, 'table: ([^\n]+)') FROM system.zookeeper WHERE path = '$2/replicas/r1_' || getMacro('replica') AND name = 'table_name';
    "
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_map (key String, secret String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key;
    CREATE TABLE old_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/replicated', 'r1_{replica}') ORDER BY key;

    CREATE TABLE swap_map (key String, secret String) ENGINE = KeeperMap('${map_path}/swap') PRIMARY KEY key;
    CREATE TABLE swap_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/swap', 'r1_{replica}') ORDER BY key;

    CREATE DATABASE ${other_database} ENGINE = Atomic;
    CREATE TABLE ${other_database}.map (key String, secret String) ENGINE = KeeperMap('${map_path}/other_map') PRIMARY KEY key;
    CREATE TABLE ${other_database}.replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/other_replicated', 'r1_{replica}') ORDER BY key;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_replicated TO ${user};
    GRANT TABLE ENGINE ON KeeperMap, TABLE ENGINE ON ReplicatedMergeTree TO ${user};

    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_replicated TO ${user};
    GRANT ALTER TABLE ON ${other_database}.* TO ${user};
"

echo "--- the grant on the names that the tables have"
show_names_in_keeper "${map_path}/map" "${path}/replicated"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- RENAME TABLE: the grant on the names that the tables had"
$CLICKHOUSE_CLIENT -q "RENAME TABLE old_map TO new_map, old_replicated TO new_replicated"
show_names_in_keeper "${map_path}/map" "${path}/replicated"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- the grant on the names that the tables have now"
$CLICKHOUSE_CLIENT -q "
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.new_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.new_replicated TO ${user};
"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- EXCHANGE TABLES: the tables of the paths have the names without the grant"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES new_map AND swap_map, new_replicated AND swap_replicated"
show_names_in_keeper "${map_path}/map" "${path}/replicated"
define_tables_with_paths "${map_path}/map" "${path}/replicated"

echo "--- and the tables of the other paths have the names with the grant"
show_names_in_keeper "${map_path}/swap" "${path}/swap"
define_tables_with_paths "${map_path}/swap" "${path}/swap"

echo "--- RENAME DATABASE: the grant on the tables of the database with the name that it had"
define_tables_with_paths "${map_path}/other_map" "${path}/other_replicated"
$CLICKHOUSE_CLIENT -q "RENAME DATABASE ${other_database} TO ${renamed_database}"
define_tables_with_paths "${map_path}/other_map" "${path}/other_replicated"

echo "--- the grant on the tables of the database with the name that it has now"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON ${renamed_database}.* TO ${user}"
define_tables_with_paths "${map_path}/other_map" "${path}/other_replicated"

echo "--- a KeeperMap table of a version that does not write the name is not known by name"
# The table that uses the path now has the name `new_map`, and the user has the grant on it.
tables_node="/test_keeper_map${map_path}/swap/metadata/tables"
table_id=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '${tables_node}'")
$CLICKHOUSE_KEEPER_CLIENT -q "rm '${tables_node}/${table_id}'"
$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (path, name, value) VALUES ('${tables_node}', '${table_id}', '')"
run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/swap') PRIMARY KEY key"

echo "--- until this version works with the table"
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE new_map;
    ATTACH TABLE new_map;
    SELECT count() FROM new_map;
"
show_names_in_keeper "${map_path}/swap" "${path}/swap"
define_tables_with_paths "${map_path}/swap" "${path}/swap"

echo "--- a replica of a version that does not keep the name in a node of its own is known by the name in its address"
# The address has the name that the table had when the replica was activated, and the table has been renamed since then:
# the user has the grant on the name that the table has now.
replica_node=$($CLICKHOUSE_CLIENT -q "SELECT '${path}/swap/replicas/r1_' || getMacro('replica')")
$CLICKHOUSE_KEEPER_CLIENT -q "rm '${replica_node}/table_name'"
$CLICKHOUSE_CLIENT -q "SELECT extract(value, 'table: ([^\n]+)') FROM system.zookeeper WHERE path = '${replica_node}' AND name = 'host'"
run_as_user "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/swap', 'r2_{replica}') ORDER BY key"

echo "--- until this version activates the replica"
$CLICKHOUSE_CLIENT -q "SYSTEM RESTART REPLICA new_replicated"
for _ in $(seq 1 600)
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${replica_node}' AND name = 'table_name'")" == "1" ] && break
    sleep 0.1
done
show_names_in_keeper "${map_path}/swap" "${path}/swap"
define_tables_with_paths "${map_path}/swap" "${path}/swap"

echo "--- the path of an object of another kind that a version without the names has created"
# A `Replicated` database has `replicas`, `counter` and `max_log_ptr`, and a replicated table has `replicas`.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) VALUES
        ('/test_keeper_map${map_path}', 'legacy_database', ''),
        ('/test_keeper_map${map_path}/legacy_database', 'metadata', ''),
        ('/test_keeper_map${map_path}/legacy_database', 'replicas', ''),
        ('/test_keeper_map${map_path}/legacy_database', 'counter', ''),
        ('/test_keeper_map${map_path}/legacy_database', 'max_log_ptr', '1'),
        ('/test_keeper_map${map_path}', 'legacy_table', ''),
        ('/test_keeper_map${map_path}/legacy_table', 'metadata', ''),
        ('/test_keeper_map${map_path}/legacy_table', 'replicas', '');
"
# It does not depend on the grants: the queries of a user with all grants.
function show_refusal()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 | grep -o -m1 -E "it is the path of an object of another kind|\([A-Z][A-Z_0-9]+\)" | head -n2
}
show_refusal "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('/test_keeper_map${map_path}/legacy_database', 'r1_{replica}') ORDER BY key"
show_refusal "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/legacy_database') PRIMARY KEY key"
show_refusal "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/legacy_table') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'copy%'"
