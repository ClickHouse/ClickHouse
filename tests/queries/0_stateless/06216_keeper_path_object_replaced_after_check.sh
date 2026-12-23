#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoint of the test pauses the query that uses the path of an object in Keeper next, whatever test it is of.
# no-ordinary-database: a `KeeperMap` table needs a UUID.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the nodes that a replicated table has in Keeper.

# With `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, a query may use the path of an object in Keeper if the user has the `ALTER` grant on the object.
# The grant is checked for the name that the object has when the path is checked. Another query can drop the object
# after that, and create another one at the same path, with another name. The query was not checked for that object.
# So the request of the query that writes to the path makes sure by itself that the object is the same,
# and a query that reads from the path looks at it once more afterwards. If the object is not the same, the query fails,
# and nothing of it is left: no replica in the new object, and no parts of the new table. The error does not tell
# what the new object has. A query of a user who may use the path of every object does not depend on what uses the path,
# and goes on.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
old_database="${CLICKHOUSE_DATABASE}_old"
new_database="${CLICKHOUSE_DATABASE}_new"
copy_database="${CLICKHOUSE_DATABASE}_copy"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
failpoint="keeper_path_pause_before_using_object"
output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.txt"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${copy_database} SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${old_database} SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${new_database} SYNC" 2>/dev/null
    rm -f "${output}"
}
trap cleanup EXIT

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

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_nodes()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '$1' ORDER BY name"
}

# `FETCH PARTITION` and `FETCH PART` also require `SELECT` on the tables that use the path of the source.
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT, ALTER FETCH PARTITION, ALTER MOVE PARTITION ON ${CLICKHOUSE_DATABASE}.own TO ${user};
    GRANT MOVE PARTITION BETWEEN SHARDS ON *.* TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.copy TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_table TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_shape TO ${user};
    GRANT ALTER TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.old_source TO ${user};
    GRANT ALTER TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.old_part_source TO ${user};
    GRANT ALTER TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.old_gone_source TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_shape_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.map_that_stays TO ${user};
    GRANT ALTER DATABASE ON ${old_database}.* TO ${user};
    GRANT CREATE DATABASE, DROP DATABASE, SHOW DATABASES ON ${copy_database}.* TO ${user};
    GRANT TABLE ENGINE ON * TO ${user};

    CREATE TABLE own (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/own', 'r1') ORDER BY x
        SETTINGS part_moves_between_shards_enable = 1;
"

echo "--- a replica of a table that is dropped after the check, with another table created at its path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_table (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/table', 'r1') ORDER BY x;
    INSERT INTO old_table VALUES (1);
"
start_and_pause "CREATE TABLE copy (x UInt64) ENGINE = ReplicatedMergeTree('${path}/table', 'r2') ORDER BY x"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_table SYNC;
    CREATE TABLE new_table (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/table', 'r1') ORDER BY x;
    INSERT INTO new_table VALUES (2);
"
resume
show_nodes "${path}/table/replicas"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy"
echo "the same query once more:"
run_as_user "CREATE TABLE copy (x UInt64) ENGINE = ReplicatedMergeTree('${path}/table', 'r2') ORDER BY x"
echo "the table created at the path has other columns, and the error does not tell them:"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_shape (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/shape', 'r1') ORDER BY x;
"
start_and_pause "CREATE TABLE copy (x UInt64) ENGINE = ReplicatedMergeTree('${path}/shape', 'r2') ORDER BY x"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_shape SYNC;
    CREATE TABLE new_shape (x UInt64, secret_column String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/shape', 'r1') ORDER BY x;
"
resume
grep -c "secret_column" "${output}"

echo "--- the parts of a table that is dropped after the check, with another table created at its path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_source (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/source', 'r1') ORDER BY x;
    INSERT INTO old_source VALUES (1);
"
start_and_pause "ALTER TABLE own FETCH PARTITION tuple() FROM '${path}/source'"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_source SYNC;
    CREATE TABLE new_source (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/source', 'r1') ORDER BY x;
    INSERT INTO new_source VALUES (2);
"
resume
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'own'"
echo "one part:"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_part_source (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/part_source', 'r1') ORDER BY x;
    INSERT INTO old_part_source VALUES (1);
"
start_and_pause "ALTER TABLE own FETCH PART 'all_0_0_0' FROM '${path}/part_source'"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_part_source SYNC;
    CREATE TABLE new_part_source (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/part_source', 'r1') ORDER BY x;
    INSERT INTO new_part_source VALUES (2);
"
resume
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'own'"
echo "a part that the table created at the path does not have:"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_gone_source (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/gone_source', 'r1') ORDER BY x;
    INSERT INTO old_gone_source VALUES (1);
"
start_and_pause "ALTER TABLE own FETCH PART 'all_0_0_0' FROM '${path}/gone_source'"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_gone_source SYNC;
    CREATE TABLE new_gone_source (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/gone_source', 'r1') ORDER BY x;
"
resume

echo "--- a table that stays is fetched from"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.new_source TO ${user}"
start_and_pause "ALTER TABLE own FETCH PARTITION tuple() FROM '${path}/source'"
resume
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'own'"

echo "--- a KeeperMap table over a table that is dropped after the check, with another table created at its path"
$CLICKHOUSE_CLIENT -q "CREATE TABLE old_map (key String, value String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key"
start_and_pause "CREATE TABLE copy_map (key String, value String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_map SYNC;
    CREATE TABLE new_map (key String, value String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key;
"
resume
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '/test_keeper_map${map_path}/map/metadata/tables'"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE copy_map"
echo "the table created at the path has another definition, and the error does not tell it:"
$CLICKHOUSE_CLIENT -q "CREATE TABLE old_shape_map (key String, value String) ENGINE = KeeperMap('${map_path}/shape_map') PRIMARY KEY key"
start_and_pause "CREATE TABLE copy_map (key String, value String) ENGINE = KeeperMap('${map_path}/shape_map') PRIMARY KEY key"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE old_shape_map SYNC;
    CREATE TABLE new_shape_map (secret_key UInt64, value String) ENGINE = KeeperMap('${map_path}/shape_map') PRIMARY KEY secret_key;
"
resume
grep -c "secret_key" "${output}"

echo "--- a KeeperMap table over a table that stays, and the names of the tables in Keeper"
$CLICKHOUSE_CLIENT -q "CREATE TABLE map_that_stays (key String, value String) ENGINE = KeeperMap('${map_path}/map_that_stays') PRIMARY KEY key"
start_and_pause "CREATE TABLE copy_map (key String, value String) ENGINE = KeeperMap('${map_path}/map_that_stays') PRIMARY KEY key"
resume
$CLICKHOUSE_CLIENT -q "
    SELECT arrayStringConcat(arraySort(groupArray(extract(value, 'table: ([a-z_]+)'))), ' ')
    FROM system.zookeeper WHERE path = '/test_keeper_map${map_path}/map_that_stays/metadata/tables'"

echo "--- a replica of a Replicated database that is dropped after the check, with another database created at its path"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${old_database} ENGINE = Replicated('${path}/database', 's1', 'r1')"
start_and_pause "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}/database', 's1', 'r2')"
$CLICKHOUSE_CLIENT -q "
    DROP DATABASE ${old_database} SYNC;
    CREATE DATABASE ${new_database} ENGINE = Replicated('${path}/database', 's1', 'r1');
"
resume
show_nodes "${path}/database/replicas"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${copy_database}'"

echo "--- the first replica of a Replicated database is created by the request that creates the database"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}/own_database', 's1', 'r1')"
$CLICKHOUSE_CLIENT -q "
    SELECT (SELECT czxid FROM system.zookeeper WHERE path = '${path}' AND name = 'own_database')
        = (SELECT czxid FROM system.zookeeper WHERE path = '${path}/own_database/replicas' AND name = 's1|r1')"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${copy_database} SYNC"

echo "--- a part is moved to another shard in the background, so only by a user who may use the path of every table"
$CLICKHOUSE_CLIENT --user "${user}" -q "ALTER TABLE own MOVE PART 'all_9_9_0' TO SHARD '${path}/source'" > "${output}" 2>&1
grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" "${output}" | head -n1
grep -o -m1 "the part is moved in the background" "${output}" | head -n1

echo "--- a table that stays gets the replica, and the replica gets the name of its table in Keeper"
$CLICKHOUSE_CLIENT -q "GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.new_table TO ${user}"
start_and_pause "CREATE TABLE copy (x UInt64) ENGINE = ReplicatedMergeTree('${path}/table', 'r2') ORDER BY x"
resume
show_nodes "${path}/table/replicas"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA copy; SELECT * FROM copy"
$CLICKHOUSE_CLIENT -q "SELECT extract(value, 'table: ([a-z_]+)') FROM system.zookeeper WHERE path = '${path}/table/replicas/r2' AND name = 'table_name'"

echo "--- a user who may use the path of every table does not depend on what uses the path"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE copy SYNC;
    GRANT ALTER TABLE ON *.* TO ${user};
"
start_and_pause "CREATE TABLE copy (x UInt64) ENGINE = ReplicatedMergeTree('${path}/table', 'r2') ORDER BY x"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE new_table SYNC;
    CREATE TABLE newer_table (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/table', 'r1') ORDER BY x;
    INSERT INTO newer_table VALUES (3);
"
resume
show_nodes "${path}/table/replicas"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA copy; SELECT * FROM copy"
echo "and may move a part to another shard:"
run_as_user "ALTER TABLE own MOVE PART 'all_9_9_0' TO SHARD '${path}/source'"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE copy SYNC;
    DROP TABLE newer_table SYNC;
    DROP TABLE new_shape SYNC;
    DROP TABLE new_source SYNC;
    DROP TABLE new_part_source SYNC;
    DROP TABLE new_gone_source SYNC;
    DROP TABLE own SYNC;
    DROP TABLE new_map SYNC;
    DROP TABLE new_shape_map SYNC;
    DROP TABLE copy_map SYNC;
    DROP TABLE map_that_stays SYNC;
"
