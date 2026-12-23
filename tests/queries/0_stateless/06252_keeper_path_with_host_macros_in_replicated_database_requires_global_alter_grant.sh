#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, a table that is defined with a path in Keeper that another table uses requires the `ALTER` grant
# on that table. The replica of a `Replicated` database that gets the query checks the path. The other replicas create
# the table from the log of the database, without the user, and expand the macros `{shard}` and `{replica}`, and the macros
# of their servers, by themselves: there the path can be the one of another table. So a path with such macros requires
# the grant `ALTER TABLE ON *.*`, unless it is the default path of the server. A `Replicated` database requires
# such macros in every explicit path, so in effect it is any explicit path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
database="${CLICKHOUSE_DATABASE}_replicated"
atomic_database="${CLICKHOUSE_DATABASE}_atomic"

# The explicit arguments of a replicated table are not allowed in a `Replicated` database by default.
# The result of a query to a `Replicated` database has the names of the hosts.
settings=(--database_replicated_allow_replicated_engine_arguments 3 --distributed_ddl_output_mode none)

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT "${settings[@]}" -q "DROP DATABASE IF EXISTS ${database} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${atomic_database} SYNC"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT "${settings[@]}" --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function tables_of_user()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '${database}' ORDER BY name"
}

$CLICKHOUSE_CLIENT "${settings[@]}" -q "
    CREATE DATABASE ${database} ENGINE = Replicated('/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}', 's1', 'r1');

    CREATE DATABASE ${atomic_database} ENGINE = Atomic;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE ON ${database}.* TO ${user};
    GRANT CREATE TABLE, DROP TABLE ON ${atomic_database}.* TO ${user};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${user};
"

echo "--- a path with the macros that the replicas expand by themselves"
run_as_user "CREATE TABLE ${database}.with_shard (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/with_shard/{shard}', '{replica}') ORDER BY id"
run_as_user "CREATE TABLE ${database}.with_replica (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/with_replica_{replica}', '{replica}') ORDER BY id"
tables_of_user

# A `Replicated` database requires the macros in an explicit path, so only the default path is left.
echo "--- the default path"
run_as_user "CREATE TABLE ${database}.default_path (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"
tables_of_user

# A database that is not `Replicated` creates the table only on the host that has got the query, which checks the path.
echo "--- a path with the macros in a database that is not Replicated"
run_as_user "CREATE TABLE ${atomic_database}.with_shard (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/plain/{shard}', 'r1') ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '${atomic_database}' ORDER BY name"

echo "--- with the grant on every table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON *.* TO ${user}"
run_as_user "CREATE TABLE ${database}.with_shard (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/with_shard/{shard}', '{replica}') ORDER BY id"
run_as_user "CREATE TABLE ${database}.with_replica (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/with_replica_{replica}', '{replica}') ORDER BY id"
tables_of_user
