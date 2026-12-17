#!/usr/bin/env bash

# A user for whom a row policy restricts the rows of a table is not allowed to rename the table: the row policy stays
# with the old name. A user who is allowed to alter the row policies of the table is not held by them, because such
# a user can lift every one of them. The grant has to cover every row policy that applies to the table that is renamed:
# the ones for its name, and the ones for all the tables of its database (`ON db.*`).
# It is also what lets a user rename a table whose row policies are for other users
# when `access_control_improvements.throw_on_unmatched_row_policies` is set.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
whole_db="${CLICKHOUSE_DATABASE}_whole"
renamed_db="${CLICKHOUSE_DATABASE}_renamed"
user="u_${CLICKHOUSE_DATABASE}"
other_user="u_other_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${db} ON ${db}.restricted, policy_${db} ON ${db}.for_others;
        DROP ROW POLICY IF EXISTS policy_${db} ON ${whole_db}.*;
        DROP USER IF EXISTS ${user}, ${other_user};
        DROP DATABASE IF EXISTS ${whole_db};
        DROP DATABASE IF EXISTS ${renamed_db};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO restricted VALUES (1, 'a'), (2, 'b');
    CREATE TABLE swap (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE for_others (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE plain (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;

    CREATE DATABASE ${whole_db} ENGINE = Atomic;
    CREATE TABLE ${whole_db}.t (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${user}, ${other_user} IDENTIFIED WITH no_password;

    -- What a rename needs, and nothing about the row policies.
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${db}.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, CREATE DATABASE, DROP DATABASE ON ${whole_db}.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, CREATE DATABASE, DROP DATABASE ON ${renamed_db}.* TO ${user};

    CREATE ROW POLICY policy_${db} ON ${db}.restricted USING tenant = 'a' TO ${user};
    CREATE ROW POLICY policy_${db} ON ${db}.for_others USING tenant = 'a' TO ${other_user};
    CREATE ROW POLICY policy_${db} ON ${whole_db}.* USING tenant = 'a' TO ${user};
"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_tables()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
}

echo "--- a row policy restricts the user, who is not allowed to alter it"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM restricted"
run_as_user "ALTER ROW POLICY policy_${db} ON ${db}.restricted USING 1"
run_as_user "RENAME TABLE restricted TO renamed"
run_as_user "EXCHANGE TABLES restricted AND swap"
run_as_user "RENAME DATABASE ${whole_db} TO ${renamed_db}"

echo "--- the grant to alter the row policies of another table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${db}.swap TO ${user}"
run_as_user "RENAME TABLE restricted TO renamed"
run_as_user "EXCHANGE TABLES restricted AND swap"
show_tables

echo "--- the grant to alter the row policies of the table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${db}.restricted TO ${user}"
run_as_user "RENAME TABLE restricted TO renamed"
show_tables
run_as_user "RENAME TABLE renamed TO restricted"
run_as_user "EXCHANGE TABLES restricted AND swap"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM swap"

echo "--- the grant for a table is not one for a row policy for all the tables of its database"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO ${whole_db}.t VALUES (1, 'a'), (2, 'b');
    GRANT ALTER ROW POLICY ON ${whole_db}.t TO ${user};
"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM ${whole_db}.t"
run_as_user "ALTER ROW POLICY policy_${db} ON ${whole_db}.* USING 1"
run_as_user "RENAME TABLE ${whole_db}.t TO ${whole_db}.t_renamed"
run_as_user "RENAME TABLE ${whole_db}.t TO ${db}.t_moved"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '${whole_db}' ORDER BY name"

echo "--- the grant to alter the row policies of the tables of the database"
run_as_user "RENAME DATABASE ${whole_db} TO ${renamed_db}"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${whole_db}.* TO ${user}"
run_as_user "RENAME DATABASE ${whole_db} TO ${renamed_db}"
$CLICKHOUSE_CLIENT -q "SELECT replaceOne(name, currentDatabase(), 'default') FROM system.databases WHERE name IN ('${whole_db}', '${renamed_db}')"

echo "--- a table whose row policies are for other users"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO for_others VALUES (1, 'a'), (2, 'b');
    EXCHANGE TABLES for_others AND plain;
    RENAME TABLE for_others TO for_others_renamed;
"
show_tables

echo "--- the grant for the tables of the database without the table"
$CLICKHOUSE_CLIENT -q "
    REVOKE ALTER ROW POLICY ON ${db}.restricted FROM ${user};
    GRANT ALTER ROW POLICY ON ${db}.* TO ${user};
    REVOKE ALTER ROW POLICY ON ${db}.restricted FROM ${user};
"
run_as_user "ALTER ROW POLICY policy_${db} ON ${db}.restricted USING 1"
run_as_user "RENAME TABLE restricted TO renamed"
show_tables
