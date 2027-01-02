#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: a query to a table that does not exist in a `Replicated` database is not sent to the cluster.

# An `UPDATE` or a `DELETE` is refused for a user for whom a row policy restricts the rows of the table, see
# `06180_update_delete_refused_under_row_policy`. With `ON CLUSTER` the hosts do not run the query as the user,
# so the initiator checks it. But the initiator may have no such table, and then it does not know which
# tables the table reads (an `Alias`, a `Merge` table) and which row policies apply to its rows. So for a user
# who is restricted by some row policy the query is refused: nobody else is going to check it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON restricted"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${restricted_user}"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS restricted"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${restricted_user} IDENTIFIED WITH no_password;
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON ${CLICKHOUSE_DATABASE}.* TO ${restricted_user};
    GRANT CLUSTER ON *.* TO ${restricted_user};

    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON restricted USING tenant = 'a' TO ${restricted_user};
"

# Prints whether the initiator has refused the query for a table that it does not have.
function refused_by_initiator()
{
    $CLICKHOUSE_CLIENT --user "${restricted_user}" -q "$1" 2>&1 | grep -o -m1 "does not exist on the initiator" | head -n1
}

refused_by_initiator "ALTER TABLE absent ON CLUSTER test_shard_localhost DELETE WHERE id = 1"
refused_by_initiator "ALTER TABLE absent ON CLUSTER test_shard_localhost UPDATE tenant = 'b' WHERE id = 1"
