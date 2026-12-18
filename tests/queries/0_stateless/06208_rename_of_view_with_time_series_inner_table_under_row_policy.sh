#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the `TimeSeries` engine is disabled in the fast-test build.

# A row policy belongs to the name of a table, so a user for whom a row policy restricts the rows of a table
# is not allowed to rename it, and neither a table whose inner tables the server renames along with it.
#
# The inner table of a materialized view with `ENGINE = TimeSeries` is a `TimeSeries` table, which keeps its rows
# in inner tables of its own. In a database without UUIDs, and on a move to such a database, the server renames
# the inner tables of both levels, so the row policies of both levels are checked.

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ordinary="${CLICKHOUSE_DATABASE}_ordinary"
atomic="${CLICKHOUSE_DATABASE}_atomic"
user="u_${CLICKHOUSE_DATABASE}"

# The name of the inner table with the tags of the view in the database with UUIDs: it is made of a UUID.
atomic_tags=""

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${ordinary}.\`.inner.tags..inner.mv\`;
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${ordinary};
    "
    if [ -n "${atomic_tags}" ]; then
        $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_atomic_${CLICKHOUSE_DATABASE} ON ${atomic}.\`${atomic_tags}\`"
    fi
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${atomic}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE ${ordinary} ENGINE = Ordinary"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${atomic} ENGINE = Atomic"

for database in "${ordinary}" "${atomic}"; do
    $CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 -q "
        CREATE TABLE ${database}.src
        (
            metric_name String,
            tags Map(String, String),
            samples Array(Tuple(timestamp DateTime64(3), value Float64))
        ) ENGINE = MergeTree ORDER BY metric_name;

        CREATE MATERIALIZED VIEW ${database}.mv ENGINE = TimeSeries AS SELECT metric_name, tags, samples FROM ${database}.src;
    "
done

atomic_tags=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '${atomic}' AND name LIKE '.inner_id.tags.%'")

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;

    -- What a rename needs, and nothing about the row policies.
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${ordinary}.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${atomic}.* TO ${user};

    -- The user reads no rows of the tables with the tags, which are the inner tables of the inner tables of the views.
    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ${ordinary}.\`.inner.tags..inner.mv\` USING 0 TO ${user};
    CREATE ROW POLICY policy_atomic_${CLICKHOUSE_DATABASE} ON ${atomic}.\`${atomic_tags}\` USING 0 TO ${user};
"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The views, their inner tables and the inner tables with the tags, with the name of the database and the UUIDs replaced.
function show_tables()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            replaceOne(database, currentDatabase(), 'db') AS database_name,
            replaceRegexpAll(name, '[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}', '<uuid>') AS table_name
        FROM system.tables
        WHERE database IN ('${ordinary}', '${atomic}') AND name != 'src'
            AND (name NOT LIKE '.inner%' OR engine = 'TimeSeries' OR name LIKE '.inner.tags.%' OR name LIKE '.inner_id.tags.%')
        ORDER BY database_name, table_name
    "
}

echo "--- a database without UUIDs: a row policy restricts the rows of an inner table of the inner table"
run_as_user "RENAME TABLE ${ordinary}.mv TO ${ordinary}.mv_renamed"
show_tables

echo "--- a move to a database without UUIDs: the same"
run_as_user "RENAME TABLE ${atomic}.mv TO ${ordinary}.mv_moved"
show_tables

echo "--- a database with UUIDs: the inner tables keep their names"
run_as_user "RENAME TABLE ${atomic}.mv TO ${atomic}.mv_renamed"
show_tables

echo "--- the grant to alter the row policies of the inner table of the view is not one for its inner tables"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${ordinary}.\`.inner.mv\` TO ${user}"
run_as_user "RENAME TABLE ${ordinary}.mv TO ${ordinary}.mv_renamed"
show_tables

echo "--- the grant to alter the row policies of the table with the tags"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${ordinary}.\`.inner.tags..inner.mv\` TO ${user}"
run_as_user "RENAME TABLE ${ordinary}.mv TO ${ordinary}.mv_renamed"
show_tables
