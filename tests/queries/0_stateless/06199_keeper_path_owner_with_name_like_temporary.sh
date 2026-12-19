#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-ordinary-database: a `KeeperMap` table needs a UUID, and a table is created with a temporary name in a database with UUIDs.
# no-fasttest: needs Keeper.
# no-replicated-database: the test run with a `Replicated` database changes the paths in Keeper that the queries give,
# and the test is about these paths.
# no-shared-merge-tree: the test is about the path of a `ReplicatedMergeTree` table in Keeper.

# `CREATE OR REPLACE TABLE` and `CREATE TABLE ... AS SELECT` create a table with a temporary name, `_tmp_replace_<hash>_<suffix>`,
# and rename it afterwards. The query tells the table the name that it is going to have, and the table keeps that name
# in its node in Keeper while it is being created. So a table is not taken for one that is being created by its name:
# a table that is renamed to such a name is known by it, and the `ALTER` grant on the name that it had before
# does not let a user define a table with its path.
# See `access_control_improvements.keeper_path_of_another_object_requires_alter_grant`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
map_path="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The user defines a `KeeperMap` table and a replicated table with the paths. Prints the errors and the tables that are created.
function define_tables_with_paths()
{
    run_as_user "CREATE TABLE copy_map (key String, secret String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key"
    run_as_user "CREATE TABLE copy_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('${path}/replicated', 'r2_{replica}') ORDER BY key"
    $CLICKHOUSE_CLIENT -q "
        SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'copy%' ORDER BY name;
        DROP TABLE IF EXISTS copy_map SYNC;
        DROP TABLE IF EXISTS copy_replicated SYNC;
    "
}

# The names of the tables that use the paths, as the tables have written them.
function show_names_in_keeper()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT extract(value, 'table: ([^\n]+)') FROM system.zookeeper WHERE path = '/test_keeper_map${map_path}/$1/metadata/tables';
        SELECT extract(value, 'table: ([^\n]+)') FROM system.zookeeper WHERE path = '${path}/$2/replicas/r1_' || getMacro('replica') AND name = 'table_name';
    "
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE old_map (key String, secret String) ENGINE = KeeperMap('${map_path}/map') PRIMARY KEY key;
    CREATE TABLE old_replicated (key String, secret String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/replicated', 'r1_{replica}') ORDER BY key;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_map TO ${user};
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.copy_replicated TO ${user};
    GRANT TABLE ENGINE ON KeeperMap, TABLE ENGINE ON ReplicatedMergeTree TO ${user};

    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_map TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}.old_replicated TO ${user};
"

echo "--- the grant on the names that the tables have"
define_tables_with_paths

echo "--- the tables are renamed to names that look like temporary ones: the grant on the names that the tables had"
$CLICKHOUSE_CLIENT -q "RENAME TABLE old_map TO _tmp_replace_a_b, old_replicated TO _tmp_replace_c_d"
show_names_in_keeper map replicated
define_tables_with_paths

echo "--- the grant on the names that the tables have now"
$CLICKHOUSE_CLIENT -q "
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}._tmp_replace_a_b TO ${user};
    GRANT ALTER TABLE ON ${CLICKHOUSE_DATABASE}._tmp_replace_c_d TO ${user};
"
define_tables_with_paths

echo "--- a table that is being created with a temporary name is known by the name that it is going to have"
# The queries read the name that the table has in Keeper while they fill the table.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE filled_map (key String, name String) ENGINE = KeeperMap('${map_path}/filled_map') PRIMARY KEY key
    AS SELECT 'name_in_keeper', extract(value, 'table: ([^\n]+)') FROM system.zookeeper
    WHERE path = '/test_keeper_map${map_path}/filled_map/metadata/tables';

    CREATE OR REPLACE TABLE filled_replicated (name String) ENGINE = ReplicatedMergeTree('${path}/filled_replicated', 'r1_{replica}') ORDER BY name
    AS SELECT extract(value, 'table: ([^\n]+)') FROM system.zookeeper
    WHERE path = '${path}/filled_replicated/replicas/r1_' || getMacro('replica') AND name = 'table_name';

    SELECT name FROM filled_map;
    SELECT name FROM filled_replicated;
"

echo "--- and by the same name when it is created"
show_names_in_keeper filled_map filled_replicated
