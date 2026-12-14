#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag zookeeper: the queue of `ON CLUSTER` queries is in Keeper.
# Tag no-replicated-database: `ON CLUSTER` queries are not for a `Replicated` database.

# A row policy belongs to the name of a table, so a user for whom a row policy restricts the rows of a table
# is not allowed to rename it. The hosts of an `ON CLUSTER` query run it without the user, so the row policies
# are checked by the initiator.
#
# A materialized view and a `TimeSeries` table keep their rows in inner tables, which may be renamed along with
# the table. The hosts rename what they have under the name, and it may be not what the initiator has:
# a materialized view where the initiator has a plain table. So the initiator does not look at its own table:
# every row policy of the database for a table with the name of an inner table counts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${db} ON ${db}.restricted, policy_${db} ON ${db}.\`.inner.plain\`;
        DROP USER IF EXISTS ${user};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${user} IDENTIFIED WITH no_password;

    -- What a rename on a cluster needs, and nothing about the row policies.
    GRANT CLUSTER ON *.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${db}.* TO ${user};

    CREATE ROW POLICY policy_${db} ON ${db}.restricted USING id = 1 TO ${user};
"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" --distributed_ddl_output_mode none -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_tables()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
}

echo "--- a row policy restricts the rows of the table"
run_as_user "RENAME TABLE ${db}.restricted TO ${db}.restricted_renamed ON CLUSTER test_shard_localhost"
show_tables

echo "--- no row policy is for the table or for an inner table"
run_as_user "RENAME TABLE ${db}.plain TO ${db}.plain_renamed ON CLUSTER test_shard_localhost"
show_tables

# The name that the inner table of a materialized view with the name `plain` has in a database without UUIDs.
# This server has no such table, and no such view.
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY policy_${db} ON ${db}.\`.inner.plain\` USING 0 TO ${user}"

echo "--- a row policy for the name of an inner table: on this server the table is a plain one"
run_as_user "RENAME TABLE ${db}.plain_renamed TO ${db}.plain"
show_tables

echo "--- the same on a cluster: a host may have a materialized view under this name"
run_as_user "RENAME TABLE ${db}.plain TO ${db}.plain_renamed ON CLUSTER test_shard_localhost"
show_tables

echo "--- the grant to alter the row policies of the inner table"
$CLICKHOUSE_CLIENT -q "GRANT ALTER ROW POLICY ON ${db}.\`.inner.plain\` TO ${user}"
run_as_user "RENAME TABLE ${db}.plain TO ${db}.plain_renamed ON CLUSTER test_shard_localhost"
show_tables
