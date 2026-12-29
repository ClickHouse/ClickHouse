#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the `TimeSeries` engine is disabled in the fast-test build.

# A row policy belongs to the name of a table, so a user for whom a row policy restricts the rows of a table
# is not allowed to rename it. A `TimeSeries` table keeps its rows in inner tables, and in a database without UUIDs
# the server renames them along with the table, because their names are made of its name. The row policies
# of the inner tables stay with the old names, so a user for whom one of them restricts the rows
# is not allowed to rename the `TimeSeries` table either.

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ordinary="${CLICKHOUSE_DATABASE}_ordinary"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${ordinary}.\`.inner.tags.ts\`;
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${ordinary};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE ${ordinary} ENGINE = Ordinary"
$CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${ordinary}.ts ENGINE = TimeSeries;

    CREATE USER ${user} IDENTIFIED WITH no_password;

    -- What a rename needs, and nothing about the row policies.
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${ordinary}.* TO ${user};

    -- The user reads no rows of the inner table with the tags.
    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ${ordinary}.\`.inner.tags.ts\` USING 0 TO ${user};
"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The table and its inner table with the tags.
function show_tables()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name FROM system.tables WHERE database = '${ordinary}' AND (name NOT LIKE '.inner.%' OR name LIKE '.inner.tags.%') ORDER BY name
    "
}

echo "--- the user for whom a row policy restricts the rows of an inner table"
run_as_user "RENAME TABLE ${ordinary}.ts TO ${ordinary}.ts_renamed"
show_tables

echo "--- the grant to alter the row policies of the table is not one for its inner tables"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${ordinary}.ts TO ${user}"
run_as_user "RENAME TABLE ${ordinary}.ts TO ${ordinary}.ts_renamed"
show_tables

echo "--- the grant to alter the row policies of the inner table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${ordinary}.\`.inner.tags.ts\` TO ${user}"
run_as_user "RENAME TABLE ${ordinary}.ts TO ${ordinary}.ts_renamed"
show_tables
