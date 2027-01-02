#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-ordinary-database: a `KeeperMap` table needs a UUID, and only a database with UUIDs creates a table with a temporary name.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# `CREATE TABLE ... AS SELECT` and `CREATE OR REPLACE TABLE` create the table with a temporary name and rename it
# afterwards. The name that such a table records in its path in Keeper, and the name that is compared with the names of
# the tables that use the path, is the name that the users know the table by. So the `ALTER` grant on this name lets
# a user define a table with this path, as for a table that is created with a plain `CREATE TABLE`.
# See `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_owner()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT replaceOne(value, currentDatabase(), 'default') FROM system.zookeeper WHERE path = '$1' AND name = '$2' FORMAT TSVRaw"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE victim_map (key String, secret String) ENGINE = KeeperMap('${map_path}/victim_map') PRIMARY KEY key
    AS SELECT 'k' AS key, 'hidden' AS secret;

    CREATE TABLE victim_replicated (key String, secret String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/victim_replicated', 'r1_{replica}') ORDER BY key
    AS SELECT 'k' AS key, 'hidden' AS secret;

    CREATE OR REPLACE TABLE replaced_map (key String, secret String) ENGINE = KeeperMap('${map_path}/replaced_map') PRIMARY KEY key;
    INSERT INTO replaced_map VALUES ('k', 'hidden');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_replicated TO ${user};
    GRANT TABLE ENGINE ON KeeperMap, TABLE ENGINE ON ReplicatedMergeTree TO ${user};
"

echo "--- the root node of the path has the name that the users know the table by"
show_owner "/test_keeper_map${map_path}" victim_map
show_owner "${path}" victim_replicated
show_owner "/test_keeper_map${map_path}" replaced_map

echo "--- without the grant on the table that uses the path"
run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/victim_map') PRIMARY KEY key"
run_as_user "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/victim_replicated', 'r2_{replica}') ORDER BY key"
run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/replaced_map') PRIMARY KEY key"
# The table of the user is created with a temporary name as well, and it is not the name of the table that uses the path.
run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/victim_map') PRIMARY KEY key AS SELECT 'x' AS key, 'y' AS secret"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'copy%'"

echo "--- with the grant on the table that uses the path"
$CLICKHOUSE_CLIENT -q "
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim_replicated TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.replaced_map TO ${user};
"
run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/victim_map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM copy_map"
run_as_user "DROP TABLE copy_map SYNC"

run_as_user "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/victim_replicated', 'r2_{replica}') ORDER BY key"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA copy_replicated"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM copy_replicated"

run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/replaced_map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM copy_map"

echo "--- a table with the name that a table of another host has at the path, created with a temporary name"
# This is what every other host of an `ON CLUSTER` query does: the name of the table is the same on all hosts,
# and the temporary names are different. The name `victim_map` is free here after the rename,
# and the table that uses the path has another name now.
$CLICKHOUSE_CLIENT -q "
    RENAME TABLE victim_map TO renamed_map;
    REVOKE ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim_map FROM ${user};
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.victim_map TO ${user};
"
run_as_user "CREATE TABLE victim_map (key String, secret String) ENGINE = KeeperMap('${map_path}/victim_map') PRIMARY KEY key AS SELECT 'own' AS key, 'row' AS secret"

# The table of another host is the node that it registers itself with, which has the name of the table.
tables_node="/test_keeper_map${map_path}/victim_map/metadata/tables"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value)
    VALUES ('${tables_node}', 'table_of_another_host', 'KeeperMap\ndatabase: ${CLICKHOUSE_DATABASE}\ntable: victim_map\n')"
run_as_user "CREATE TABLE victim_map (key String, secret String) ENGINE = KeeperMap('${map_path}/victim_map') PRIMARY KEY key AS SELECT 'own' AS key, 'row' AS secret"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM victim_map ORDER BY key"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '${tables_node}/table_of_another_host'"
