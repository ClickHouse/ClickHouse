#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest
# no-ordinary-database: a `KeeperMap` table needs a UUID.
# no-fasttest: needs Keeper.

# The creation of a table removes what is left of a dropped table at its path (the node `dropped`, or `metadata/dropped`
# of a `KeeperMap` table) with everything inside the path. Such a node does not tell that nothing else is there:
# whoever defines an object creates the nodes above its path, with any names. So with
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration of the tests
# enables, such a path requires the grant `ALTER TABLE ON *.*`, and the objects inside it stay.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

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

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT TABLE ENGINE ON KeeperMap TO ${user};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${user};
"

echo "--- a replicated table at a path with the node dropped, which is the path of another table"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE victim (key UInt64, value String) ENGINE = KeeperMap('${path}/outer/log') PRIMARY KEY key;
    INSERT INTO victim VALUES (1, 'secret');
"
run_as_user "CREATE TABLE bait (key UInt64, value String) ENGINE = KeeperMap('${path}/outer/dropped') PRIMARY KEY key"
run_as_user "CREATE TABLE copy (key UInt64) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/outer', 'r1') ORDER BY key"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy"
$CLICKHOUSE_CLIENT -q "SELECT * FROM victim"

echo "--- a KeeperMap table at a path with the node metadata/dropped, which is the path of another table"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE victim_of_map (key UInt64, value String) ENGINE = KeeperMap('${path}/outer_of_map/data/victim') PRIMARY KEY key;
    INSERT INTO victim_of_map VALUES (2, 'secret');
"
run_as_user "CREATE TABLE bait_of_map (key UInt64, value String) ENGINE = KeeperMap('${path}/outer_of_map/metadata/dropped') PRIMARY KEY key"
run_as_user "CREATE TABLE copy_map (key UInt64, value String) ENGINE = KeeperMap('${path}/outer_of_map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy_map"
$CLICKHOUSE_CLIENT -q "SELECT * FROM victim_of_map"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE bait SYNC;
    DROP TABLE bait_of_map SYNC;
    DROP TABLE victim_of_map SYNC;
    DROP TABLE victim SYNC;
"
