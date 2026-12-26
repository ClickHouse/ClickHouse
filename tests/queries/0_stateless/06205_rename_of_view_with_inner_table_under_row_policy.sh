#!/usr/bin/env bash

# A row policy belongs to the name of a table, so a user for whom a row policy restricts the rows of a table
# is not allowed to rename it. A materialized view keeps its rows in an inner table, and the server renames
# the inner table along with the view if its name is made of the name of the view: in a database without UUIDs,
# and when the view moves to such a database. The row policy of the inner table stays with the old name too,
# so a user for whom it restricts the rows is not allowed to rename the view either.

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ordinary="${CLICKHOUSE_DATABASE}_ordinary"
atomic="${CLICKHOUSE_DATABASE}_atomic"
user="u_${CLICKHOUSE_DATABASE}"

# The name of the inner table of the view in the database with UUIDs. It is known after the view is created.
atomic_inner=""

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${ordinary}.\`.inner.mv\`"
    if [ -n "${atomic_inner}" ]; then
        $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${atomic}.\`${atomic_inner}\`"
    fi
    $CLICKHOUSE_CLIENT -q "
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${ordinary};
        DROP DATABASE IF EXISTS ${atomic};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 -q "CREATE DATABASE ${ordinary} ENGINE = Ordinary"
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${atomic} ENGINE = Atomic;

    CREATE TABLE ${ordinary}.src (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW ${ordinary}.mv ENGINE = MergeTree ORDER BY id AS SELECT * FROM ${ordinary}.src;
    INSERT INTO ${ordinary}.src VALUES (1, 'a'), (2, 'b');

    CREATE TABLE ${atomic}.src (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW ${atomic}.mv ENGINE = MergeTree ORDER BY id AS SELECT * FROM ${atomic}.src;
    INSERT INTO ${atomic}.src VALUES (1, 'a'), (2, 'b');

    CREATE USER ${user} IDENTIFIED WITH no_password;

    -- What a rename needs, and nothing about the row policies.
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${ordinary}.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${atomic}.* TO ${user};

    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ${ordinary}.\`.inner.mv\` USING tenant = 'a' TO ${user};
"

# The inner table of the view in the database with UUIDs has the UUID of the view in its name.
atomic_inner=$($CLICKHOUSE_CLIENT -q "SELECT '.inner_id.' || toString(uuid) FROM system.tables WHERE database = '${atomic}' AND name = 'mv'")
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ${atomic}.\`${atomic_inner}\` USING tenant = 'a' TO ${user}"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

# The tables of the database, with the UUID in the name of an inner table replaced.
function show_tables()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT replaceRegexpOne(name, '^\\\\.inner_id\\\\..*', '.inner_id.<uuid>') FROM system.tables WHERE database = '$1' ORDER BY name
    "
}

echo "--- a database without UUIDs: the inner table would be renamed along with the view"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM ${ordinary}.\`.inner.mv\`"
run_as_user "RENAME TABLE ${ordinary}.mv TO ${ordinary}.mv_renamed"
show_tables "${ordinary}"

echo "--- a table that the row policy is not about"
run_as_user "RENAME TABLE ${ordinary}.src TO ${ordinary}.src_renamed"
show_tables "${ordinary}"

echo "--- a table that the server does not have: the row policy is for the inner table of another view, so it is not about this table"
run_as_user "RENAME TABLE ${ordinary}.no_such_table TO ${ordinary}.no_such_table_renamed"

echo "--- the grant to alter the row policies of the view is not one for its inner table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${ordinary}.mv TO ${user}"
run_as_user "RENAME TABLE ${ordinary}.mv TO ${ordinary}.mv_renamed"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${ordinary}.\`.inner.mv\` TO ${user}"
run_as_user "RENAME TABLE ${ordinary}.mv TO ${ordinary}.mv_renamed"
show_tables "${ordinary}"

echo "--- a database with UUIDs: the inner table keeps its name, and the row policy with it"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM ${atomic}.\`${atomic_inner}\`"
run_as_user "RENAME TABLE ${atomic}.mv TO ${atomic}.mv_renamed"
show_tables "${atomic}"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM ${atomic}.\`${atomic_inner}\`"

echo "--- the view moves to the database without UUIDs: the inner table would get a name made of the name of the view"
run_as_user "RENAME TABLE ${atomic}.mv_renamed TO ${ordinary}.mv_moved"
show_tables "${atomic}"
