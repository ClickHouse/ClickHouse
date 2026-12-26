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
# every row policy of the database for a name that an inner table of the renamed table can have counts.
# Such a name is made of the name of the table (`.inner.<name>`), or of its UUID (`.inner_id.<UUID>`):
# an inner table with a name of the second kind is renamed along only if the table moves to another database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
other_db="${CLICKHOUSE_DATABASE}_other"
user="u_${CLICKHOUSE_DATABASE}"
inner_id=".inner_id.00000000-0000-0000-0000-000000006209"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS
            policy_${db} ON ${db}.restricted,
            policy_${db} ON ${db}.\`.inner.plain\`,
            policy_${db} ON ${db}.\`.inner.tags..inner.plain_renamed\`,
            policy_${db} ON ${db}.\`.inner.other\`,
            policy_${db} ON ${db}.\`${inner_id}\`;
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${other_db};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE DATABASE ${other_db};

    CREATE USER ${user} IDENTIFIED WITH no_password;

    -- What a rename on a cluster needs, and nothing about the row policies.
    GRANT CLUSTER ON *.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${db}.* TO ${user};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${other_db}.* TO ${user};

    CREATE ROW POLICY policy_${db} ON ${db}.restricted USING id = 1 TO ${user};

    -- The names of inner tables that have nothing to do with a table with the name \`plain\` while it stays
    -- in its database: of a materialized view with the name \`other\`, and of a table with a UUID.
    -- This server has no such tables.
    CREATE ROW POLICY policy_${db} ON ${db}.\`.inner.other\` USING 0 TO ${user};
    CREATE ROW POLICY policy_${db} ON ${db}.\`${inner_id}\` USING 0 TO ${user};
"

# Prints the name of the error, if any.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" --distributed_ddl_output_mode none -q "$1" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_tables()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() OR database = '${other_db}' ORDER BY name"
}

echo "--- a row policy restricts the rows of the table"
run_as_user "RENAME TABLE ${db}.restricted TO ${db}.restricted_renamed ON CLUSTER test_shard_localhost"
show_tables

echo "--- no row policy is for the table or for a name that an inner table of it can have"
run_as_user "RENAME TABLE ${db}.plain TO ${db}.plain_renamed ON CLUSTER test_shard_localhost"
show_tables

echo "--- a move to another database: an inner table with a name made of a UUID is renamed along"
run_as_user "RENAME TABLE ${db}.plain_renamed TO ${other_db}.plain_renamed ON CLUSTER test_shard_localhost"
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

# The inner table of a materialized view with `ENGINE = TimeSeries` is a `TimeSeries` table, which has inner tables
# of its own. This is the name of one of them for a view with the name `plain_renamed`.
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY policy_${db} ON ${db}.\`.inner.tags..inner.plain_renamed\` USING 0 TO ${user}"

echo "--- a row policy for the name of an inner table of an inner table"
run_as_user "RENAME TABLE ${db}.plain_renamed TO ${db}.plain ON CLUSTER test_shard_localhost"
show_tables
