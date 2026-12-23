#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the nodes that a replicated table has in Keeper.

# With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, what uses a path in Keeper is found out by reading every part of the path above it.
# - Every part is the beginning of the path, so the work is quadratic in the depth of the path. A path with too much
#   of it is refused before anything is read, whatever query gives the path.
# - A path with an empty part is not a path of Keeper. It is refused by the check as well, at once.
# - A part of the path is the path of a table created by a version that keeps no names in Keeper only if its node
#   `metadata` has the definition of a table. The nodes with the names that a table has inside are not enough:
#   whoever defines an object creates the nodes above its path, with any names, and such nodes would close
#   all the paths through the node above them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
database_with_deep_path="${CLICKHOUSE_DATABASE}_deep"
query_id="${CLICKHOUSE_DATABASE}_fetch_from_deep_path"

function cleanup()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '${path}/legacy'" 2>/dev/null
}
trap cleanup EXIT

# Prints the name of the error, if any.
function show_error()
{
    grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE destination (key UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/destination', 'r1_{replica}') ORDER BY key;
"

echo "--- a path of 100 000 parts"
# The path has 200 KB: more than an argument of a command may have, and less than a query may have.
# The parts above it have 10 GB in total.
deep_path="/$(yes 'a/' | head -n 100000 | tr -d '\n')t"

echo "ALTER TABLE destination FETCH PARTITION tuple() FROM '${deep_path}'" \
    | $CLICKHOUSE_CLIENT --query_id "${query_id}" --max_memory_usage 32000000 2>&1 | show_error
echo "CREATE TABLE deep (key UInt64) ENGINE = ReplicatedMergeTree('${deep_path}', 'r1_{replica}') ORDER BY key" \
    | $CLICKHOUSE_CLIENT 2>&1 | show_error
echo "CREATE TABLE deep (key String, value String) ENGINE = KeeperMap('${deep_path}') PRIMARY KEY key" \
    | $CLICKHOUSE_CLIENT 2>&1 | show_error
echo "CREATE DATABASE ${database_with_deep_path} ENGINE = Replicated('${deep_path}', 's1', 'r1')" \
    | $CLICKHOUSE_CLIENT 2>&1 | show_error

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT memory_usage < 100000000 FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '${query_id}' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing');
"

echo "--- a path with an empty part"
$CLICKHOUSE_CLIENT -q "CREATE TABLE with_empty_part (key UInt64) ENGINE = ReplicatedMergeTree('${path}/a//t', 'r1_{replica}') ORDER BY key" 2>&1 | show_error
$CLICKHOUSE_CLIENT -q "CREATE TABLE with_empty_part (key String, value String) ENGINE = KeeperMap('/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/a//t') PRIMARY KEY key" 2>&1 | show_error
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${database_with_deep_path} ENGINE = Replicated('${path}/a//d', 's1', 'r1')" 2>&1 | show_error

echo "--- a path of 20 parts is used as before"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE deep_enough (key UInt64) ENGINE = ReplicatedMergeTree('${path}/$(yes 'a/' | head -n 20 | tr -d '\n')t', 'r1_{replica}') ORDER BY key;
    INSERT INTO deep_enough VALUES (1);
    SELECT count() FROM deep_enough;
"

echo "--- nodes with the names of the nodes of a table above a path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE under_metadata (key UInt64) ENGINE = ReplicatedMergeTree('${path}/shared/metadata/t', 'r1_{replica}') ORDER BY key;
    CREATE TABLE under_replicas (key UInt64) ENGINE = ReplicatedMergeTree('${path}/shared/replicas/t', 'r1_{replica}') ORDER BY key;
    CREATE TABLE under_data (key UInt64) ENGINE = ReplicatedMergeTree('${path}/shared/data/t', 'r1_{replica}') ORDER BY key;
    CREATE TABLE next_to_nodes (key UInt64) ENGINE = ReplicatedMergeTree('${path}/shared/t', 'r1_{replica}') ORDER BY key;

    CREATE TABLE named_metadata (key UInt64) ENGINE = ReplicatedMergeTree('${path}/named/metadata', 'r1_{replica}') ORDER BY key;
    CREATE TABLE named_replicas (key UInt64) ENGINE = ReplicatedMergeTree('${path}/named/replicas', 'r1_{replica}') ORDER BY key;
    CREATE TABLE named_data (key UInt64) ENGINE = ReplicatedMergeTree('${path}/named/data', 'r1_{replica}') ORDER BY key;
    CREATE TABLE next_to_tables (key UInt64) ENGINE = ReplicatedMergeTree('${path}/named/t', 'r1_{replica}') ORDER BY key;

    SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'next_to_%' ORDER BY name;
"

echo "--- a table of a version that keeps no names in Keeper above a path"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) VALUES
        ('${path}', 'legacy', ''),
        ('${path}/legacy', 'metadata', 'metadata format version: 1\ndate column: \nsampling expression: \nindex granularity: 8192\nmode: 0\nsign column: \nprimary key: key\n'),
        ('${path}/legacy', 'replicas', '');
"
$CLICKHOUSE_CLIENT -q "CREATE TABLE inside_legacy (key UInt64) ENGINE = ReplicatedMergeTree('${path}/legacy/inner', 'r1_{replica}') ORDER BY key" 2>&1 | show_error
