#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: `CREATE TABLE ... CLONE AS` is not supported in a `Replicated` database.

# `CREATE TABLE ... CLONE AS` creates a table and attaches all the partitions of the source table to it, as they
# are stored, so the row policies of the source table do not filter the rows. A user for whom a row policy
# restricts the rows of the source would read all of them in the new table, so the query is refused.
# `CREATE OR REPLACE TABLE ... CLONE AS` checks the access by itself and attaches the partitions without
# the access check, and it is refused too.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"
free_user="u_free_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON source"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_all_${CLICKHOUSE_DATABASE} ON source"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${restricted_user}, ${free_user}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE source (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2;
    INSERT INTO source VALUES (1, 'a'), (2, 'b'), (3, 'a'), (4, 'b');

    CREATE TABLE plain_source (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2;
    INSERT INTO plain_source VALUES (5, 'c');

    CREATE USER ${restricted_user}, ${free_user} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${restricted_user}, ${free_user};
    GRANT TABLE ENGINE ON MergeTree TO ${restricted_user}, ${free_user};

    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON source USING tenant = 'a' TO ${restricted_user};
    CREATE ROW POLICY policy_all_${CLICKHOUSE_DATABASE} ON source USING 1 TO ${free_user}, CURRENT_USER;
"

# Prints the name of the error, if any.
function run_as()
{
    local user="$1"
    $CLICKHOUSE_CLIENT --user "${user}" -q "$2" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

echo "--- the user reads a part of the rows"
$CLICKHOUSE_CLIENT --user "${restricted_user}" -q "SELECT count() FROM source"

echo "--- and does not get all of them in a clone of the table"
run_as "${restricted_user}" "CREATE TABLE clone CLONE AS source"
run_as "${restricted_user}" "CREATE OR REPLACE TABLE clone CLONE AS source"
# The table is created before the partitions are attached, and it is left empty.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM clone"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM source"

echo "--- a table without a row policy"
run_as "${restricted_user}" "CREATE OR REPLACE TABLE clone CLONE AS plain_source"
$CLICKHOUSE_CLIENT -q "SELECT * FROM clone ORDER BY id"

echo "--- a user whom no row policy restricts"
run_as "${free_user}" "CREATE OR REPLACE TABLE clone CLONE AS source"
$CLICKHOUSE_CLIENT -q "SELECT * FROM clone ORDER BY id"
