#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest
# no-parallel: the failpoints of the test fail the renames of the `Replicated` databases, whatever test they are of.
# no-fasttest: needs Keeper, and a test that runs alone is kept out of the fast test.

# A `Replicated` database keeps its name in its path in Keeper, and the `ALTER` grant on this name lets a user define
# a database with this path, as does the right to create a database with the same name. A rename cannot change the name
# of the database and the name in Keeper at once, and a request to Keeper can fail. A name that the database does not have
# anymore must not let anyone use the path. So with
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration of the tests
# enables, a database takes its name out of Keeper before it is renamed, and it is not renamed if it cannot do it.
# After the rename it writes the name that it has, and repeats the write if it fails. Until then the database has no name
# in Keeper, and the path of a database without a name requires the grant on everything.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
old_database="${CLICKHOUSE_DATABASE}_old"
new_database="${CLICKHOUSE_DATABASE}_new"
copy_database="${CLICKHOUSE_DATABASE}_copy"
path="/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/renamed"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT keeper_path_fail_to_withdraw_database_name;
        SYSTEM DISABLE FAILPOINT keeper_path_fail_to_publish_database_name;
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${copy_database} SYNC;
        DROP DATABASE IF EXISTS ${old_database} SYNC;
        DROP DATABASE IF EXISTS ${new_database} SYNC;
    "
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The databases of the test, and the name that the database has written to its path.
function show_names()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT replaceOne(name, '${CLICKHOUSE_DATABASE}', 'database') FROM system.databases
        WHERE startsWith(name, '${CLICKHOUSE_DATABASE}_') ORDER BY name;
        SELECT 'in Keeper: ' || if(value = '', 'no name', replaceOne(value, '${CLICKHOUSE_DATABASE}', 'database'))
        FROM system.zookeeper WHERE path = '${path}' AND name = 'first_replica_database_name';
    "
}

function name_in_keeper()
{
    $CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '${path}' AND name = 'first_replica_database_name'"
}

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${old_database} ENGINE = Replicated('${path}', 's1', 'r1');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE DATABASE, DROP DATABASE, SHOW DATABASES ON ${copy_database}.* TO ${user};
    GRANT CREATE DATABASE, DROP DATABASE, SHOW DATABASES ON ${old_database}.* TO ${user};
    GRANT TABLE ENGINE ON * TO ${user};
    GRANT ALTER DATABASE ON ${old_database}.* TO ${user};
"

echo "--- a database that cannot take its name out of Keeper is not renamed"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT keeper_path_fail_to_withdraw_database_name"
run "RENAME DATABASE ${old_database} TO ${new_database}"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT keeper_path_fail_to_withdraw_database_name"
show_names

echo "--- a database that could not write its name after the rename has no name in Keeper"
# The database writes a message to the log when it cannot write its name, and the query is not to show it.
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
    SYSTEM ENABLE FAILPOINT keeper_path_fail_to_publish_database_name;
    RENAME DATABASE ${old_database} TO ${new_database};
"
show_names

echo "--- so the grant on the name that it had is not for its path, nor is the right to create a database with that name"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}', 's1', 'r2')"
run_as_user "CREATE DATABASE ${old_database} ENGINE = Replicated('${path}', 's1', 'r2')"

echo "--- nor is the grant on the name that it has, until the database writes this name"
$CLICKHOUSE_CLIENT -q "GRANT ALTER DATABASE ON ${new_database}.* TO ${user}"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}', 's1', 'r2')"
show_names

echo "--- the database repeats the write when it looks at its log the next time"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "
    SYSTEM DISABLE FAILPOINT keeper_path_fail_to_publish_database_name;
    CREATE TABLE ${new_database}.t (x UInt8) ENGINE = Memory;
"
for _ in $(seq 1 600)
do
    [ "$(name_in_keeper)" == "${new_database}" ] && break
    sleep 0.1
done
show_names

echo "--- the name that it had is still not for its path"
$CLICKHOUSE_CLIENT -q "REVOKE ALTER DATABASE ON ${new_database}.* FROM ${user}"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}', 's1', 'r2')"
run_as_user "CREATE DATABASE ${old_database} ENGINE = Replicated('${path}', 's1', 'r2')"

echo "--- and the grant on the name that it has is"
$CLICKHOUSE_CLIENT -q "GRANT ALTER DATABASE ON ${new_database}.* TO ${user}"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}', 's1', 'r2')"
# The replicas of the database, as it knows them.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.clusters WHERE cluster = '${new_database}'"
