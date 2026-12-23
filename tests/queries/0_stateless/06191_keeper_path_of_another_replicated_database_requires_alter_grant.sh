#!/usr/bin/env bash
# Tags: zookeeper

# A `Replicated` database that is defined with a path in Keeper that another database uses is one more replica
# of that database: it gets all its tables. With
# `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables, it requires the `ALTER` grant on the database that uses the path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
victim_database="${CLICKHOUSE_DATABASE}_victim"
copy_database="${CLICKHOUSE_DATABASE}_copy"
path="/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${copy_database} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${victim_database} SYNC"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${victim_database} ENGINE = Replicated('${path}/victim', 's1', 'r1');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE DATABASE, DROP DATABASE, SHOW DATABASES ON ${copy_database}.* TO ${user};
    GRANT TABLE ENGINE ON * TO ${user};
"

echo "--- the path of another database"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}/victim', 's1', 'r2')"

echo "--- a path inside the path of another database, and a path that has other paths inside"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}/victim/metadata/x', 's1', 'r2')"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}', 's1', 'r2')"

echo "--- a path that nothing uses"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}/copy', 's1', 'r1')"
run_as_user "DROP DATABASE ${copy_database} SYNC"

echo "--- with the grant on the database that uses the path"
$CLICKHOUSE_CLIENT -q "GRANT ALTER DATABASE ON ${victim_database}.* TO ${user}"
run_as_user "CREATE DATABASE ${copy_database} ENGINE = Replicated('${path}/victim', 's1', 'r2')"
# The replicas of the database, as it knows them.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.clusters WHERE cluster = '${victim_database}'"
