#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: a `KeeperMap` table needs a UUID.
# no-fasttest: needs Keeper.

# A `KeeperMap` table that is defined with a path in Keeper that another table uses works with the data of that table.
# With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, it requires the `ALTER` grant on the table that has created the path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
other_database="${CLICKHOUSE_DATABASE}_other"
path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${other_database} SYNC"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE victim (key String, secret String) ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key;
    INSERT INTO victim VALUES ('k', 'hidden');

    CREATE DATABASE ${other_database} ENGINE = Atomic;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.copy TO ${user};
    GRANT CREATE TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.victim TO ${user};
    GRANT TABLE ENGINE ON KeeperMap TO ${user};
"

echo "--- the root node of the path has the name of the table"
$CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(value, currentDatabase(), 'default') FROM system.zookeeper
    WHERE path = '/test_keeper_map${path}' AND name = 'victim' FORMAT TSVRaw"

echo "--- the path of another table"
run_as_user "CREATE TABLE copy (key String, secret String) ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key"

echo "--- a path inside the path of another table, and a path that has other paths inside"
run_as_user "CREATE TABLE copy (key String, secret String) ENGINE = KeeperMap('${path}/victim/data/x') PRIMARY KEY key"
run_as_user "CREATE TABLE copy (key String, secret String) ENGINE = KeeperMap('${path}') PRIMARY KEY key"

echo "--- a path that nothing uses"
run_as_user "CREATE TABLE copy (key String, secret String) ENGINE = KeeperMap('${path}/copy') PRIMARY KEY key"
run_as_user "DROP TABLE copy SYNC"

echo "--- a host of an ON CLUSTER query does not know the user"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${other_database}.copy ON CLUSTER test_shard_localhost (key String, secret String)
    ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key" 2>&1 \
    | grep -o -m1 "an object with another name uses this path" | head -n1

echo "--- with the grant on the table that uses the path"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim TO ${user}"
run_as_user "CREATE TABLE copy (key String, secret String) ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM copy"
run_as_user "DROP TABLE copy SYNC"
$CLICKHOUSE_CLIENT -q "REVOKE ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim FROM ${user}"
run_as_user "CREATE TABLE copy (key String, secret String) ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key"

echo "--- a table with the name that a table of another host has works with the same data"
# The table that uses the path has another name after the rename. So the name is free here,
# and it is not a name of a table that uses the path anymore.
$CLICKHOUSE_CLIENT -q "RENAME TABLE victim TO renamed"
run_as_user "CREATE TABLE victim (key String, secret String) ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key"

# The table of another host is the node that it registers itself with, which has the name of the table.
tables_node="/test_keeper_map${path}/victim/metadata/tables"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value)
    VALUES ('${tables_node}', 'table_of_another_host', 'KeeperMap\ndatabase: ${CLICKHOUSE_DATABASE}\ntable: victim\n')"
run_as_user "CREATE TABLE victim (key String, secret String) ENGINE = KeeperMap('${path}/victim') PRIMARY KEY key"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM victim"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '${tables_node}/table_of_another_host'"
