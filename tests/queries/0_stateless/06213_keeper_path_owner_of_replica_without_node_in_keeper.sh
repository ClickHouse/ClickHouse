#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# A table that uses a path in Keeper keeps its name there, and the `ALTER` grant on this name lets a user define a table
# with this path. The replicas of a replicated table keep the name in their own nodes, and the table that creates the path
# also writes its name to the root node of the path. This record is not updated, so it is the name of the table only while
# a replica has not written its address yet. A table whose replica has no node in Keeper anymore has no name there,
# whatever the record tells: the table could be renamed since it has created the path, and it has no node to tell it with.
# The path of a table without a name requires the grant on everything.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/lost"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP USER IF EXISTS ${user};
        DROP TABLE IF EXISTS old_name SYNC;
        DROP TABLE IF EXISTS new_name SYNC;
    "
    # What is left of the table: its replica has no node, so the table does not remove the path.
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '${path}'" >& /dev/null
}
trap cleanup EXIT

# The user defines a table with the path. Prints the error, if any, and the table if it is created.
function define_table_with_path()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "
        CREATE TABLE copy (key String, secret String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/lost', 'r2_{replica}')
            ORDER BY key
    " 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
    $CLICKHOUSE_CLIENT -q "
        SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'copy';
        DROP TABLE IF EXISTS copy SYNC;
    "
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_name (key String, secret String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/lost', 'r1_{replica}')
        ORDER BY key;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy TO ${user};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_name TO ${user};
"

echo "--- the replica loses its node in Keeper, and the root node has the name of the table that has created the path"
replica=$($CLICKHOUSE_CLIENT -q "SELECT 'r1_' || getMacro('replica')")
$CLICKHOUSE_CLIENT -q "DETACH TABLE old_name"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '${path}/replicas/${replica}'"
$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE old_name;
    SELECT count() FROM system.zookeeper WHERE path = '${path}/replicas';
    SELECT position(value, 'old_name') > 0 FROM system.zookeeper WHERE path = '/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}' AND name = 'lost';
"

echo "--- the table has no name in Keeper, so the grant on its name is not for its path"
define_table_with_path

echo "--- and the grant on the name that it had is not either, after the table is renamed"
$CLICKHOUSE_CLIENT -q "RENAME TABLE old_name TO new_name"
define_table_with_path
