#!/usr/bin/env bash

# The server applies an `UPDATE` or a `DELETE` to all the rows of the table and executes the subqueries of
# the mutation by itself, so the row policies of the user take no part in it. A user for whom a row policy
# restricts the rows that the mutation works with would change the rows that the policy hides, and find out
# about them. So such a mutation is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"
free_user="u_free_${CLICKHOUSE_DATABASE}"
atomic_db="${CLICKHOUSE_DATABASE}_atomic"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON restricted"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_all_${CLICKHOUSE_DATABASE} ON restricted"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${restricted_user}, ${free_user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${atomic_db}"
    $CLICKHOUSE_CLIENT -q "DROP VIEW IF EXISTS other_view"
    $CLICKHOUSE_CLIENT -q "DROP VIEW IF EXISTS restricted_view"
    $CLICKHOUSE_CLIENT -q "DROP VIEW IF EXISTS restricted_view_of_definer"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS two_columns"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS other"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS plain"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS restricted"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64, tenant String, secret String) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO restricted VALUES (1, 'a', 'visible'), (2, 'b', 'hidden');

    CREATE TABLE plain (id UInt64, value String) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO plain VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four');

    CREATE DATABASE ${atomic_db} ENGINE = Atomic;
    CREATE TABLE ${atomic_db}.plain (id UInt64, value String) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO ${atomic_db}.plain VALUES (1, 'one'), (3, 'three'), (4, 'four');

    CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO other VALUES (1);
    CREATE VIEW other_view AS SELECT id FROM other;
    CREATE VIEW restricted_view AS SELECT id FROM restricted;
    CREATE VIEW restricted_view_of_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM restricted;

    CREATE USER ${restricted_user}, ${free_user} IDENTIFIED WITH no_password;
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON ${CLICKHOUSE_DATABASE}.* TO ${restricted_user}, ${free_user};
    GRANT SELECT, ALTER UPDATE ON ${atomic_db}.* TO ${restricted_user};
    GRANT CREATE TEMPORARY TABLE, CLUSTER ON *.* TO ${restricted_user}, ${free_user};

    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON restricted USING tenant = 'a' TO ${restricted_user};
    CREATE ROW POLICY policy_all_${CLICKHOUSE_DATABASE} ON restricted USING 1 TO ${free_user}, CURRENT_USER;
"

# Prints the name of the error, if any.
function run_as()
{
    local user="$1"
    $CLICKHOUSE_CLIENT --user "${user}" --mutations_sync 2 --enable_lightweight_update 1 -q "$2" 2>&1 \
        | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

echo "--- the table of the mutation is restricted for the user"
$CLICKHOUSE_CLIENT --user "${restricted_user}" -q "SELECT count() FROM restricted"
run_as "${restricted_user}" "ALTER TABLE restricted UPDATE secret = 'changed' WHERE 1"
run_as "${restricted_user}" "ALTER TABLE restricted DELETE WHERE tenant = 'b'"
run_as "${restricted_user}" "DELETE FROM restricted WHERE tenant = 'b'"
run_as "${restricted_user}" "UPDATE restricted SET secret = 'changed' WHERE 1"

echo "--- a subquery reads a table that is restricted for the user"
run_as "${restricted_user}" "ALTER TABLE plain UPDATE value = (SELECT any(secret) FROM restricted WHERE tenant = 'b') WHERE 1"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id IN (SELECT id FROM restricted WHERE secret = 'hidden')"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE (id, 'b', 'hidden') IN restricted"
run_as "${restricted_user}" "DELETE FROM plain WHERE id IN (SELECT id FROM restricted WHERE secret = 'hidden')"

echo "--- a subquery reads the restricted table through something else"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id IN (SELECT id FROM restricted_view)"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id IN restricted_view"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id IN (SELECT id FROM merge(currentDatabase(), '^restricted\$'))"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id IN (WITH hidden AS (SELECT id FROM restricted WHERE secret = 'hidden') SELECT id FROM hidden)"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id IN (SELECT id FROM other WHERE id = (SELECT max(id) FROM restricted))"
run_as "${restricted_user}" "ALTER TABLE plain UPDATE value = 'changed' WHERE id = 1, UPDATE value = (SELECT any(secret) FROM restricted) WHERE id = 2"

echo "--- on a cluster"
run_as "${restricted_user}" "ALTER TABLE restricted ON CLUSTER test_shard_localhost DELETE WHERE tenant = 'b'"
run_as "${restricted_user}" "ALTER TABLE plain ON CLUSTER test_shard_localhost DELETE WHERE id IN (SELECT id FROM restricted WHERE secret = 'hidden')"
run_as "${restricted_user}" "DELETE FROM plain ON CLUSTER test_shard_localhost WHERE id IN (SELECT id FROM restricted WHERE secret = 'hidden')"

echo "--- nothing has changed"
$CLICKHOUSE_CLIENT -q "SELECT * FROM restricted ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT * FROM plain ORDER BY id"

echo "--- mutations that do not work with the restricted rows"
# Prints the name of the error, if any, and the value of the first row.
function update_as_restricted()
{
    run_as "${restricted_user}" "ALTER TABLE plain UPDATE value = $1 WHERE id IN $2"
    $CLICKHOUSE_CLIENT -q "SELECT value FROM plain WHERE id = 1"
}
update_as_restricted "'from a table'" "(SELECT id FROM other)"
update_as_restricted "'from a table as a set'" "other"
update_as_restricted "'from a view'" "(SELECT id FROM other_view)"
update_as_restricted "'from a merge'" "(SELECT id FROM merge(currentDatabase(), '^other\$'))"
update_as_restricted "'from a function'" "(SELECT number FROM numbers(2) WHERE number = 1)"
# The name of a common table expression hides the table with this name: the table is not read.
update_as_restricted "'from an expression'" "(WITH restricted AS (SELECT 1 AS id) SELECT id FROM restricted)"
# A view that is read as its definer is read this way by the mutation as well.
update_as_restricted "(SELECT 'from a view of a definer with ' || count() || ' rows' FROM restricted_view_of_definer)" "(SELECT 1)"
# An assignment under a constant condition is not computed, and the mutation is accepted whatever is written in it.
# The check does not ask more of it.
run_as "${restricted_user}" "ALTER TABLE plain UPDATE value = toString(now(exists((SELECT 1)))) WHERE NULL"
# The assignments are analyzed together: one can use an alias that is defined in another one.
$CLICKHOUSE_CLIENT -q "CREATE TABLE two_columns (id UInt64, x UInt64, y UInt64) ENGINE = MergeTree ORDER BY id; INSERT INTO two_columns VALUES (1, 0, 0);"
run_as "${restricted_user}" "ALTER TABLE two_columns UPDATE x = (1 AS a), y = a + (SELECT 1) WHERE id = 1 SETTINGS alter_update_mode = 'heavy'"
$CLICKHOUSE_CLIENT -q "SELECT * FROM two_columns"
run_as "${restricted_user}" "ALTER TABLE plain DELETE WHERE id = 2"
run_as "${restricted_user}" "DELETE FROM plain WHERE id = 3"
$CLICKHOUSE_CLIENT -q "SELECT * FROM plain ORDER BY id"

echo "--- a lightweight update is executed by the query of the user, so its subqueries read only the rows of the user"
# The updated table is in an `Atomic` database, whatever the database of the test is. The replicas of a `Replicated`
# database execute the update as well, and not as the user, so there it is refused:
# `06190_lightweight_update_in_replicated_database_refused_under_row_policy`.
run_as "${restricted_user}" "UPDATE ${atomic_db}.plain SET value = 'changed' WHERE id IN (SELECT id + 1 FROM ${CLICKHOUSE_DATABASE}.restricted WHERE secret = 'hidden')"
run_as "${restricted_user}" "UPDATE ${atomic_db}.plain SET value = (SELECT 'sees ' || toString(groupArray(secret)) FROM ${CLICKHOUSE_DATABASE}.restricted) WHERE id = 4"
$CLICKHOUSE_CLIENT -q "SELECT * FROM ${atomic_db}.plain ORDER BY id"

echo "--- a user whom no row policy restricts"
run_as "${free_user}" "ALTER TABLE restricted UPDATE secret = 'changed' WHERE tenant = 'b'"
run_as "${free_user}" "ALTER TABLE plain DELETE WHERE id IN (SELECT id FROM restricted_view WHERE id = 1)"
run_as "${free_user}" "ALTER TABLE plain UPDATE value = (SELECT any(secret) FROM restricted WHERE tenant = 'b') WHERE 1"
$CLICKHOUSE_CLIENT -q "SELECT * FROM restricted ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT * FROM plain ORDER BY id"
