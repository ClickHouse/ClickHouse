#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoints of the test fail the renames of the tables that keep their names in Keeper, whatever test they are of.
# no-ordinary-database: a `KeeperMap` table needs a UUID, and the test is about the renames in a database with UUIDs.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# A table that uses a path in Keeper keeps its name there, and the `ALTER` grant on this name lets a user define a table
# with this path. A rename cannot change the name of the table and the name in Keeper at once, and a request to Keeper
# can fail. A name that the table does not have anymore must not let anyone use the path. So with
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration of the tests
# enables, a table takes its name out of Keeper before it is renamed, and it is not renamed if it cannot do it.
# After the rename it writes the name that it has, and repeats the write if it fails. Until then the table has no name
# in Keeper, and the path of a table without a name requires the grant on everything.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/map"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/replicated"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT keeper_path_fail_to_withdraw_table_name;
        SYSTEM DISABLE FAILPOINT keeper_path_fail_to_publish_table_name;
        DROP USER IF EXISTS ${user};
    "
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The user defines a `KeeperMap` table and a replicated table with the paths. Prints the errors and the tables that are created.
function define_tables_with_paths()
{
    run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}') PRIMARY KEY key"
    run_as_user "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}', 'r2_{replica}') ORDER BY key"
    $CLICKHOUSE_CLIENT -q "
        SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'copy%' ORDER BY name;
        DROP TABLE IF EXISTS copy_map SYNC;
        DROP TABLE IF EXISTS copy_replicated SYNC;
    "
}

function name_of_map_in_keeper()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT if(value = '', 'no name', extract(value, 'table: ([^\n]+)'))
        FROM system.zookeeper WHERE path = '/test_keeper_map${map_path}/metadata/tables'"
}

function name_of_replica_in_keeper()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT if(value LIKE '%\ntable: \n%', 'no name', extract(value, 'table: ([^\n]+)'))
        FROM system.zookeeper WHERE path = '${path}/replicas/r1_' || getMacro('replica') AND name = 'host'"
}

# The names of the tables that use the paths, as the tables have written them.
function show_names_in_keeper()
{
    name_of_map_in_keeper
    name_of_replica_in_keeper
}

# The replica checks its session of Keeper every second, and repeats a write of its name that has failed then.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_map (key String, secret String) ENGINE = KeeperMap('${map_path}') PRIMARY KEY key;
    CREATE TABLE old_replicated (key String, secret String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/replicated', 'r1_{replica}')
        ORDER BY key SETTINGS zookeeper_session_expiration_check_period = 1;
    CREATE TABLE occupied (key String) ENGINE = Memory;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_replicated TO ${user};
    GRANT TABLE ENGINE ON KeeperMap, TABLE ENGINE ON ReplicatedMergeTree TO ${user};

    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_replicated TO ${user};
"

echo "--- a table that cannot take its name out of Keeper is not renamed"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT keeper_path_fail_to_withdraw_table_name"
run "RENAME TABLE old_map TO new_map"
run "RENAME TABLE old_replicated TO new_replicated"
run "EXCHANGE TABLES old_replicated AND occupied"
$CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT keeper_path_fail_to_withdraw_table_name;
    SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'occupied' ORDER BY name;
"
show_names_in_keeper

echo "--- a table that is not renamed after that writes back the name that it has"
# The query is refused when the table has taken its name out of Keeper already.
run "RENAME DICTIONARY old_map TO new_map"
run "RENAME DICTIONARY old_replicated TO new_replicated"
show_names_in_keeper

echo "--- a table that could not write its name after the rename has no name in Keeper"
# The tables write a warning to the log when they cannot write their names, and the query is not to show it.
$CLICKHOUSE_CLIENT --send_logs_level=error -q "
    SYSTEM ENABLE FAILPOINT keeper_path_fail_to_publish_table_name;
    RENAME TABLE old_map TO new_map, old_replicated TO new_replicated;
    SELECT name FROM system.tables WHERE database = currentDatabase() AND name != 'occupied' ORDER BY name;
"
show_names_in_keeper

echo "--- so the grant on the name that it had is not for its path"
define_tables_with_paths

echo "--- nor is the grant on the name that it has, until the table writes this name"
$CLICKHOUSE_CLIENT -q "
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.new_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.new_replicated TO ${user};
"
define_tables_with_paths

echo "--- the tables repeat the write: a KeeperMap table when it is used, and a replica when it checks its session"
$CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT keeper_path_fail_to_publish_table_name;
    SELECT count() FROM new_map;
"
for _ in $(seq 1 600)
do
    [ "$(name_of_replica_in_keeper)" == "new_replicated" ] && break
    sleep 0.1
done
show_names_in_keeper
define_tables_with_paths
