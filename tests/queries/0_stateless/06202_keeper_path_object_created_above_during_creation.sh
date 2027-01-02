#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoint of the test pauses the query that creates an object in Keeper next, whatever test it is of.
# no-ordinary-database: a `KeeperMap` table needs a UUID.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the nodes that a replicated table has in Keeper.

# With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, the path of an object in Keeper is not inside the path of another object, and has nothing
# but the object inside. A query checks it before it creates the object, and another query can create an object
# above the path, or nodes inside it, after that. So the request that creates the object checks it by itself,
# and it creates the nodes above the path as well: the query fails, and nothing of it is left inside the other object.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
failpoint="keeper_path_pause_before_creating_object"
nested_database="${CLICKHOUSE_DATABASE}_nested"
output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.txt"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${nested_database} SYNC" 2>/dev/null
    rm -f "${output}"
}
trap cleanup EXIT

# Starts the query, and waits until it stops before the request that creates its object in Keeper.
# The path of the object is checked by then.
function start_and_pause()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    $CLICKHOUSE_CLIENT -q "$1" > "${output}" 2>&1 &
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
}

# Lets the query go on, and prints the name of its error, if any.
function resume()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    wait
    grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" "${output}" | head -n1
}

function show_nodes()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '$1' ORDER BY name"
}

echo "--- a replicated table inside the log of a replicated table that is created after the check"
start_and_pause "CREATE TABLE inside_log (key UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/victim/log/log-0000000000', 'r1_{replica}') ORDER BY key"
$CLICKHOUSE_CLIENT -q "CREATE TABLE victim (key UInt64) ENGINE = ReplicatedMergeTree('${path}/victim', 'r1_{replica}') ORDER BY key"
resume
show_nodes "${path}/victim/log"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO victim VALUES (1);
    SELECT count() FROM victim;
    EXISTS TABLE inside_log;
"

echo "--- a Replicated database inside the replicas of a replicated table that is created after the check"
start_and_pause "CREATE DATABASE ${nested_database} ENGINE = Replicated('${path}/victim_of_database/replicas/r2', 's1', 'r1')"
$CLICKHOUSE_CLIENT -q "CREATE TABLE victim_of_database (key UInt64) ENGINE = ReplicatedMergeTree('${path}/victim_of_database', 'r1') ORDER BY key"
resume
show_nodes "${path}/victim_of_database/replicas"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${nested_database}'"

echo "--- a KeeperMap table inside the log of a replicated table that is created after the check"
start_and_pause "CREATE TABLE map_inside_log (key String, value String) ENGINE = KeeperMap('${map_path}/victim_of_map/log/map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "CREATE TABLE victim_of_map (key UInt64) ENGINE = ReplicatedMergeTree('/test_keeper_map${map_path}/victim_of_map', 'r1_{replica}') ORDER BY key"
resume
show_nodes "/test_keeper_map${map_path}/victim_of_map/log"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE map_inside_log"

# A node with nothing inside: what is left above the path of a table that is dropped.
function create_empty_node()
{
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE temporary (key UInt64) ENGINE = ReplicatedMergeTree('/test_keeper_map${map_path}/$1/temporary', 'r1_{replica}') ORDER BY key;
        DROP TABLE temporary SYNC;
    "
}

echo "--- a KeeperMap table takes an empty node above the path of a replicated table after the check"
create_empty_node taken
start_and_pause "CREATE TABLE inside_map (key UInt64) ENGINE = ReplicatedMergeTree('/test_keeper_map${map_path}/taken/inner', 'r1_{replica}') ORDER BY key"
$CLICKHOUSE_CLIENT -q "CREATE TABLE map_over_node (key String, value String) ENGINE = KeeperMap('${map_path}/taken') PRIMARY KEY key"
resume
show_nodes "/test_keeper_map${map_path}/taken"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO map_over_node VALUES ('k', 'v');
    SELECT * FROM map_over_node;
    EXISTS TABLE inside_map;
"

echo "--- a replicated table is created inside an empty node that a KeeperMap table is going to take"
create_empty_node filled
start_and_pause "CREATE TABLE map_over_table (key String, value String) ENGINE = KeeperMap('${map_path}/filled') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "CREATE TABLE inside_node (key UInt64) ENGINE = ReplicatedMergeTree('/test_keeper_map${map_path}/filled/inner', 'r1_{replica}') ORDER BY key"
resume
show_nodes "/test_keeper_map${map_path}/filled"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO inside_node VALUES (1);
    SELECT count() FROM inside_node;
    EXISTS TABLE map_over_table;
"
