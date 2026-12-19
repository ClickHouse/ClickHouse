#!/usr/bin/env bash

# A row policy belongs to the name of a table. A table that gets another name is left without the row policies
# of the old name, so a user for whom a row policy restricts the rows of a table would read all of them
# after renaming the table. So such a user is not allowed to rename the table, to exchange it with another one,
# or to rename its database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
other_db="${CLICKHOUSE_DATABASE}_other"
renamed_db="${CLICKHOUSE_DATABASE}_renamed"
whole_db="${CLICKHOUSE_DATABASE}_whole"
restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"
free_user="u_free_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${db} ON ${db}.restricted, policy_${db} ON ${other_db}.restricted;
        DROP ROW POLICY IF EXISTS policy_all_${db} ON ${db}.restricted, policy_all_${db} ON ${other_db}.restricted;
        DROP USER IF EXISTS ${restricted_user}, ${free_user};
        DROP DATABASE IF EXISTS ${other_db};
        DROP DATABASE IF EXISTS ${renamed_db};
        DROP ROW POLICY IF EXISTS policy_${db} ON ${whole_db}.*;
        DROP DATABASE IF EXISTS ${whole_db};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO restricted VALUES (1, 'a'), (2, 'b');
    CREATE TABLE plain (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO plain VALUES (3, 'c');

    CREATE DATABASE ${other_db} ENGINE = Atomic;
    CREATE TABLE ${other_db}.restricted (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO ${other_db}.restricted VALUES (1, 'a'), (2, 'b');

    CREATE DATABASE ${whole_db} ENGINE = Atomic;
    CREATE TABLE ${whole_db}.t (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${restricted_user}, ${free_user} IDENTIFIED WITH no_password;
    GRANT ALL ON ${db}.* TO ${restricted_user}, ${free_user};
    GRANT ALL ON ${other_db}.* TO ${restricted_user}, ${free_user};
    GRANT ALL ON ${renamed_db}.* TO ${restricted_user}, ${free_user};
    GRANT ALL ON ${whole_db}.* TO ${restricted_user}, ${free_user};
    -- The user owns the tables but not their row policies: a user who is allowed to alter the row policies of a table
    -- is not held by them, see 06204_rename_by_user_who_may_alter_row_policies.
    REVOKE CREATE ROW POLICY, ALTER ROW POLICY, DROP ROW POLICY ON ${db}.* FROM ${restricted_user};
    REVOKE CREATE ROW POLICY, ALTER ROW POLICY, DROP ROW POLICY ON ${other_db}.* FROM ${restricted_user};
    REVOKE CREATE ROW POLICY, ALTER ROW POLICY, DROP ROW POLICY ON ${renamed_db}.* FROM ${restricted_user};
    REVOKE CREATE ROW POLICY, ALTER ROW POLICY, DROP ROW POLICY ON ${whole_db}.* FROM ${restricted_user};

    CREATE ROW POLICY policy_${db} ON ${db}.restricted, policy_${db} ON ${other_db}.restricted
        USING tenant = 'a' TO ${restricted_user};
    CREATE ROW POLICY policy_all_${db} ON ${db}.restricted, policy_all_${db} ON ${other_db}.restricted
        USING 1 TO ${free_user}, CURRENT_USER;
    CREATE ROW POLICY policy_${db} ON ${whole_db}.* USING tenant = 'a' TO ${restricted_user};
"

# Prints the name of the error, if any.
function run_as()
{
    local user="$1"
    $CLICKHOUSE_CLIENT --user "${user}" -q "$2" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

echo "--- the user reads a part of the rows"
$CLICKHOUSE_CLIENT --user "${restricted_user}" -q "SELECT count() FROM restricted"

echo "--- and does not give the table another name"
run_as "${restricted_user}" "RENAME TABLE restricted TO renamed"
run_as "${restricted_user}" "RENAME TABLE plain TO plain_renamed, restricted TO renamed"
run_as "${restricted_user}" "EXCHANGE TABLES restricted AND plain"
run_as "${restricted_user}" "EXCHANGE TABLES plain AND restricted"
run_as "${restricted_user}" "RENAME DATABASE ${other_db} TO ${renamed_db}"
run_as "${restricted_user}" "RENAME DATABASE ${whole_db} TO ${renamed_db}"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name IN ('${other_db}', '${whole_db}')"
$CLICKHOUSE_CLIENT --user "${restricted_user}" -q "SELECT count() FROM restricted"

echo "--- a table without a row policy"
run_as "${restricted_user}" "RENAME TABLE plain TO plain_renamed"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"

echo "--- a user whom no row policy restricts"
run_as "${free_user}" "EXCHANGE TABLES restricted AND plain_renamed"
run_as "${free_user}" "EXCHANGE TABLES restricted AND plain_renamed"
run_as "${free_user}" "RENAME TABLE restricted TO renamed"
run_as "${free_user}" "RENAME DATABASE ${other_db} TO ${renamed_db}"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${renamed_db}'"
