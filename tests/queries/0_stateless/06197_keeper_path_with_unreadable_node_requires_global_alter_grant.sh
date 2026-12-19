#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-replicated-database, no-shared-merge-tree
# no-parallel: Keeper answers a read of a node of another identity with `ZNOAUTH`, which ends the session that the server
# has in Keeper (`ZooKeeper::receiveEvent`), and the tests that run at the same time use this session.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# A node that another identity of Keeper has created with its access control list cannot be read by the server.
# So what uses a path that has such a node, in the path itself or above it, is not known. With
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, such a path requires the `ALTER TABLE` and `ALTER DATABASE` grants at the global level.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"

# The path is at the top level of Keeper: a node of another identity can only be created
# inside a node that this identity may write to.
root="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}_other_identity"
keeper_other="$CLICKHOUSE_BINARY keeper-client --port $CLICKHOUSE_PORT_KEEPER --connection-timeout 60 --session-timeout 60 --operation-timeout 60 --identity other_user:other_secret"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $keeper_other -q "rmr '${root}'"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" "${@:2}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

$keeper_other -q "touch '${root}'"

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${user};
"

echo "--- a node above the path cannot be read, and the nodes between them do not exist"
run_as_user "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree('/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}_other_identity/absent/table', 'r1') ORDER BY id"

echo "--- the node right above the path cannot be read"
run_as_user "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree('${root}/table', 'r1') ORDER BY id"

echo "--- the node of the path cannot be read"
run_as_user "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree('${root}', 'r1') ORDER BY id"

echo "--- the grant ALTER TABLE at the global level is not enough: the node that cannot be read can be the path of a database"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON *.* TO ${user}"
run_as_user "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree('${root}/table', 'r1') ORDER BY id"

echo "--- with the grants of both kinds at the global level the path is not refused, and Keeper refuses to create the table there"
$CLICKHOUSE_CLIENT -q "GRANT ALTER DATABASE ON *.* TO ${user}"
# Without the retries: the failure of Keeper is not a transient one.
run_as_user "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree('${root}/absent/table', 'r1') ORDER BY id" --keeper_max_retries 0

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase()"
