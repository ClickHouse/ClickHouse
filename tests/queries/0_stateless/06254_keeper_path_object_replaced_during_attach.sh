#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoint of the test pauses the query that uses the path of an object in Keeper next, whatever test it is of.
# no-ordinary-database: a `KeeperMap` table needs a UUID.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about a replicated table.

# A full-syntax ATTACH is a definition that the user supplies, so with
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration of the tests
# enables, its path in Keeper is checked as the one of a CREATE. Another query can drop the object after the check,
# and create another one at the same path, with another name. The query was not checked for that object. So the table
# that is attached uses what it reads from the path only if the object is the same, and the error does not tell
# what the new object has.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
failpoint="keeper_path_pause_before_using_object"
output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.txt"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}" 2>/dev/null
    rm -f "${output}"
}
trap cleanup EXIT

# A full-syntax ATTACH to an `Atomic` database has the UUID of the table.
function uuid()
{
    $CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()"
}

# Starts the query of the user, and waits until it stops: the path is checked by then, and it is not used yet.
function start_and_pause()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" > "${output}" 2>&1 &
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"
}

# Lets the query go on, and prints the name of its error, if any.
function resume()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    wait
    grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" "${output}" | head -n1
}

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.copy TO ${user};
    GRANT CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_table TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_active TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_map TO ${user};
    GRANT TABLE ENGINE ON * TO ${user};
"

echo "--- a replicated table that is dropped after the check, with another table created at its path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_table (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/table', 'r1') ORDER BY x;
"
start_and_pause "ATTACH TABLE copy UUID '$(uuid)' (x UInt64) ENGINE = ReplicatedMergeTree('${path}/table', 'r2') ORDER BY x"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_table SYNC;
    CREATE TABLE new_table (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/table', 'r1') ORDER BY x;
"
resume
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy"

echo "--- the table created at the path has an active replica with the name of the attached one, and the error does not tell it"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_active (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/active', 'r1') ORDER BY x;
"
start_and_pause "ATTACH TABLE copy UUID '$(uuid)' (x UInt64) ENGINE = ReplicatedMergeTree('${path}/active', 'r2') ORDER BY x"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_active SYNC;
    CREATE TABLE new_active (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/active', 'r2') ORDER BY x;
"
resume
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy"

echo "--- the table at the path stays the same: the table is attached"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.new_table TO ${user}"
start_and_pause "ATTACH TABLE copy UUID '$(uuid)' (x UInt64) ENGINE = ReplicatedMergeTree('${path}/table', 'r2') ORDER BY x"
resume
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy"
$CLICKHOUSE_CLIENT -q "DROP TABLE copy SYNC"

echo "--- a KeeperMap table that is dropped after the check, with another table with other columns created at its path"
$CLICKHOUSE_CLIENT -q "CREATE TABLE old_map (key String, value String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key"
start_and_pause "ATTACH TABLE copy_map UUID '$(uuid)' (key String, value String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_map SYNC;
    CREATE TABLE new_map (secret_key UInt64, value String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY secret_key;
"
resume
grep -c "secret_key" "${output}"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy_map"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE new_table SYNC;
    DROP TABLE new_active SYNC;
    DROP TABLE new_map SYNC;
"
