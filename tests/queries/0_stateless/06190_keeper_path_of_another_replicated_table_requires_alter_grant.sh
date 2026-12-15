#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths. The tables of a `Replicated` database have a test of their own.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# A table that is defined with a path in Keeper that another table uses is one more replica of that table,
# so whoever may define it may read and change that table. With
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, it requires the `ALTER` grant on a table that uses the path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
other_database="${CLICKHOUSE_DATABASE}_other"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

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
    CREATE TABLE victim (id UInt64, secret String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/victim', 'r1_{replica}') ORDER BY id;
    INSERT INTO victim VALUES (1, 'hidden');

    CREATE DATABASE ${other_database} ENGINE = Atomic;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT, ALTER FETCH PARTITION ON ${CLICKHOUSE_DATABASE}.copy TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT, ALTER FETCH PARTITION ON ${CLICKHOUSE_DATABASE}.own TO ${user};
    GRANT CREATE TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.victim TO ${user};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${user};
"

echo "--- the root node of the path has the name of the table"
$CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(value, currentDatabase(), 'default') FROM system.zookeeper WHERE path = '${path}' AND name = 'victim' FORMAT TSVRaw"

echo "--- the path of another table"
run_as_user "CREATE TABLE copy (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/victim', 'r2_{replica}') ORDER BY id"
# Without the columns the structure would be read from the path.
run_as_user "CREATE TABLE copy ENGINE = ReplicatedMergeTree('${path}/victim', 'r2_{replica}') ORDER BY id"

echo "--- a path inside the path of another table, and a path that has other paths inside"
run_as_user "CREATE TABLE copy (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/victim/replicas/x', 'r2_{replica}') ORDER BY id"
run_as_user "CREATE TABLE copy (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}', 'r2_{replica}') ORDER BY id"

echo "--- a path that nothing uses"
run_as_user "CREATE TABLE own (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/own', 'r1_{replica}') ORDER BY id"

echo "--- parts are fetched from the path of another table"
run_as_user "ALTER TABLE own FETCH PARTITION tuple() FROM '${path}/victim'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'own'"

echo "--- a host of an ON CLUSTER query does not know the user"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${other_database}.copy ON CLUSTER test_shard_localhost (id UInt64, secret String)
    ENGINE = ReplicatedMergeTree('${path}/victim', 'r3_{replica}') ORDER BY id" 2>&1 \
    | grep -o -m1 "an object with another name uses this path" | head -n1

echo "--- with the grant on the table that uses the path"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim TO ${user}"
run_as_user "ALTER TABLE own FETCH PARTITION tuple() FROM '${path}/victim'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'own'"
run_as_user "CREATE TABLE copy (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/victim', 'r2_{replica}') ORDER BY id"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA copy"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM copy"
run_as_user "DROP TABLE copy SYNC"
$CLICKHOUSE_CLIENT -q "REVOKE ALTER TABLE ON ${CLICKHOUSE_DATABASE}.victim FROM ${user}"
run_as_user "CREATE TABLE copy (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/victim', 'r2_{replica}') ORDER BY id"

echo "--- a table with the name that a replica of another host has is one more replica of the table"
# The table that uses the path has another name after the rename. So the name is free here,
# and it is not a name of a table that uses the path anymore.
$CLICKHOUSE_CLIENT -q "RENAME TABLE victim TO renamed"
run_as_user "CREATE TABLE victim (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/victim', 'r4_{replica}') ORDER BY id"

# A replica of another host is a replica whose node in Keeper has the name of the table of that host.
# On one server such a replica can only be created with another name, so the name in its node is rewritten.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE replica_of_another_host (id UInt64, secret String)
    ENGINE = ReplicatedMergeTree('${path}/victim', 'r3_{replica}') ORDER BY id"
replica_node=$($CLICKHOUSE_CLIENT -q "SELECT '${path}/victim/replicas/r3_' || getMacro('replica')")
name_in_keeper=$($CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(value, 'table: replica_of_another_host', 'table: victim') FROM system.zookeeper
    WHERE path = '${replica_node}' AND name = 'table_name' FORMAT TSVRaw")
# The shell has removed the line feed at the end of the name.
$CLICKHOUSE_KEEPER_CLIENT -q "set '${replica_node}/table_name' '${name_in_keeper}\n'"
run_as_user "CREATE TABLE victim (id UInt64, secret String) ENGINE = ReplicatedMergeTree('${path}/victim', 'r4_{replica}') ORDER BY id"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA victim"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM victim"
