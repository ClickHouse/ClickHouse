#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-ordinary-database: a `KeeperMap` table needs a UUID.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# The path of an object in Keeper cannot be inside the path of another object: what is inside the path of an object
# belongs to it. A `Replicated` database writes a mark to the root node of its path. A database of a version that
# did not write the mark gets it only when a replica is added to it. Until then the database is known by the nodes
# inside its path: `replicas`, `counter`, and `max_log_ptr` with the number of the last entry of its log.
# A path inside the path of such a database is refused as well.
#
# The names of these nodes do not tell a database by themselves. The root node of a table has any name, so a user
# who may create tables can create nodes with these names, and the paths next to them have to remain usable.
# See `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

inner_database="${CLICKHOUSE_DATABASE}_inside"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
# The path of a `KeeperMap` table is inside the prefix from the configuration of the server.
keeper_path="/test_keeper_map${map_path}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP DATABASE IF EXISTS ${inner_database} SYNC;
        DROP TABLE IF EXISTS replicated_inside SYNC;
        DROP TABLE IF EXISTS replicated_deep_inside SYNC;
        DROP TABLE IF EXISTS map_inside SYNC;
        DROP TABLE IF EXISTS map_next SYNC;
        DROP TABLE IF EXISTS map_next_to_tables SYNC;
        DROP TABLE IF EXISTS named_replicas SYNC;
        DROP TABLE IF EXISTS named_counter SYNC;
        DROP TABLE IF EXISTS named_max_log_ptr SYNC;
        DROP TABLE IF EXISTS replicated_next SYNC;
    "
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '${keeper_path}'" 2>/dev/null
}
trap cleanup EXIT

# Prints what the query is refused with, if it is. It does not depend on the grants: the queries of a user with all grants.
function show_refusal()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 \
        | grep -o -m1 -E "the path of an object cannot be inside the path of another one|\([A-Z][A-Z_0-9]+\)" | head -n2
}

# A table next to the database, which creates the nodes above the path of the database as well.
$CLICKHOUSE_CLIENT -q "CREATE TABLE map_next (key String, value String) ENGINE = KeeperMap('${map_path}/next_to_database') PRIMARY KEY key"

# The database as a version without the mark has created it: nothing is written to the root node.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) VALUES
        ('${keeper_path}', 'old_database', ''),
        ('${keeper_path}/old_database', 'log', ''),
        ('${keeper_path}/old_database', 'replicas', ''),
        ('${keeper_path}/old_database', 'counter', ''),
        ('${keeper_path}/old_database', 'metadata', ''),
        ('${keeper_path}/old_database', 'max_log_ptr', '1'),
        ('${keeper_path}/old_database', 'logs_to_keep', '1000');
"

echo "--- a path inside the path of a Replicated database without the mark"
show_refusal "CREATE TABLE replicated_inside (key String) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/old_database/table', 'r1_{replica}') ORDER BY key"
show_refusal "CREATE TABLE replicated_deep_inside (key String) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/old_database/some/deep/table', 'r1_{replica}') ORDER BY key"
show_refusal "CREATE TABLE map_inside (key String, value String) ENGINE = KeeperMap('${map_path}/old_database/map') PRIMARY KEY key"
show_refusal "CREATE DATABASE ${inner_database} ENGINE = Replicated('${keeper_path}/old_database/database', 's1', 'r1')"

echo "--- nothing is created"
$CLICKHOUSE_CLIENT -q "
    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
    SELECT count() FROM system.databases WHERE name = '${inner_database}';
    SELECT name FROM system.zookeeper WHERE path = '${keeper_path}/old_database' ORDER BY name;
"

echo "--- nodes with the names of the nodes of a database are not a database"
# The root nodes of three tables. The value of the root node of a table is not a number,
# so the paths next to these tables are not inside the path of a database.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE named_replicas (key String) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/shared/replicas', 'r1_{replica}') ORDER BY key;
    CREATE TABLE named_counter (key String) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/shared/counter', 'r1_{replica}') ORDER BY key;
    CREATE TABLE named_max_log_ptr (key String) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/shared/max_log_ptr', 'r1_{replica}') ORDER BY key;
    SELECT name FROM system.zookeeper WHERE path = '${keeper_path}/shared' ORDER BY name;
"
show_refusal "CREATE TABLE replicated_next (key String) ENGINE = ReplicatedMergeTree('/test_keeper_map/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/shared/child', 'r1_{replica}') ORDER BY key"
show_refusal "CREATE TABLE map_next_to_tables (key String, value String) ENGINE = KeeperMap('${map_path}/shared/other_child') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
