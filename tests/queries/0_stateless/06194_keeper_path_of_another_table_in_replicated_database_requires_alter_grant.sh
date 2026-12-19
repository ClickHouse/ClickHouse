#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, a table that is defined with a path in Keeper that another table uses requires the `ALTER` grant
# on that table. A `Replicated` database creates its tables from a log of queries, without the user who has
# submitted them. The replica that has got the query checks the grants of that user nevertheless.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
database="${CLICKHOUSE_DATABASE}_replicated"
tables_path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
keeper_map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

# The explicit arguments of a replicated table are not allowed in a `Replicated` database by default.
# The result of a query to a `Replicated` database has the names of the hosts.
settings=(--database_replicated_allow_replicated_engine_arguments 3 --distributed_ddl_output_mode none)

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT "${settings[@]}" -q "DROP DATABASE IF EXISTS ${database} SYNC"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT "${settings[@]}" --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function count_tables_of_user()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '${database}' AND name LIKE 'copy%'"
}

replicated_copy="CREATE TABLE ${database}.copy_replicated (id UInt64, secret String)
    ENGINE = ReplicatedMergeTree('${tables_path}/victim/{shard}', 'r2_{replica}') ORDER BY id"
keeper_map_copy="CREATE TABLE ${database}.copy_keeper_map (key String, secret String)
    ENGINE = KeeperMap('${keeper_map_path}/victim') PRIMARY KEY key"

$CLICKHOUSE_CLIENT "${settings[@]}" -q "
    CREATE DATABASE ${database} ENGINE = Replicated('/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}', 's1', 'r1');

    CREATE TABLE ${database}.victim_replicated (id UInt64, secret String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/victim/{shard}', 'r1_{replica}') ORDER BY id;
    INSERT INTO ${database}.victim_replicated VALUES (1, 'hidden');

    CREATE TABLE ${database}.victim_keeper_map (key String, secret String)
    ENGINE = KeeperMap('${keeper_map_path}/victim') PRIMARY KEY key;
    INSERT INTO ${database}.victim_keeper_map VALUES ('k', 'hidden');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT, ALTER FETCH PARTITION ON ${database}.copy_replicated TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${database}.copy_keeper_map TO ${user};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${user};
    GRANT TABLE ENGINE ON KeeperMap TO ${user};
"

echo "--- the path of another table"
run_as_user "${replicated_copy}"
run_as_user "${keeper_map_copy}"
count_tables_of_user

echo "--- a path that nothing uses"
# An explicit path in a `Replicated` database has the macros that the other replicas expand by themselves,
# and it requires the grant `ALTER TABLE ON *.*`, see 06252_keeper_path_with_host_macros_in_replicated_database_requires_global_alter_grant.
# The default path does not.
run_as_user "CREATE TABLE ${database}.copy_replicated (id UInt64, secret String) ENGINE = ReplicatedMergeTree ORDER BY id"
run_as_user "CREATE TABLE ${database}.copy_keeper_map (key String, secret String)
    ENGINE = KeeperMap('${keeper_map_path}/copy') PRIMARY KEY key"
count_tables_of_user

# `FETCH PARTITION` is not a query for the log of the database: the replica that has got it runs it by itself,
# as the user. The path of the victim has the name of the shard of the database in the place of the macro.
echo "--- a fetch from the path of another table into a table of the user"
run_as_user "ALTER TABLE ${database}.copy_replicated FETCH PARTITION tuple() FROM '${tables_path}/victim/s1'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = '${database}' AND table = 'copy_replicated'"

run_as_user "DROP TABLE ${database}.copy_replicated SYNC"
run_as_user "DROP TABLE ${database}.copy_keeper_map SYNC"

echo "--- with the grant on the table that uses the path"
$CLICKHOUSE_CLIENT -q "
    GRANT ALTER TABLE ON ${database}.victim_replicated TO ${user};
    GRANT ALTER TABLE ON ${database}.victim_keeper_map TO ${user};
"
run_as_user "${replicated_copy}"
run_as_user "${keeper_map_copy}"

echo "--- with the grant on every table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON *.* TO ${user}"
run_as_user "${replicated_copy}"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA ${database}.copy_replicated"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM ${database}.copy_replicated"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM ${database}.copy_keeper_map"
