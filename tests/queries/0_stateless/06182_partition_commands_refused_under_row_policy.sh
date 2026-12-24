#!/usr/bin/env bash

# `ATTACH PARTITION ... FROM`, `REPLACE PARTITION ... FROM` and `MOVE PARTITION ... TO TABLE` take the parts of
# a table to another table as they are stored, so the row policies of the source table do not filter the rows.
# A user for whom a row policy restricts the rows of the source would read all of them in the destination,
# so the command is refused.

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

    CREATE TABLE destination (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2;

    CREATE USER ${restricted_user}, ${free_user} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, ALTER ON ${CLICKHOUSE_DATABASE}.* TO ${restricted_user}, ${free_user};
    GRANT CLUSTER ON *.* TO ${restricted_user}, ${free_user};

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

echo "--- and does not take the parts of the table to another table"
run_as "${restricted_user}" "ALTER TABLE destination ATTACH PARTITION ID '0' FROM source"
run_as "${restricted_user}" "ALTER TABLE destination ATTACH PARTITION ALL FROM source"
run_as "${restricted_user}" "ALTER TABLE destination REPLACE PARTITION ID '0' FROM source"
run_as "${restricted_user}" "ALTER TABLE source MOVE PARTITION ID '0' TO TABLE destination"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM destination"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM source"

echo "--- on a cluster"
run_as "${restricted_user}" "ALTER TABLE source ON CLUSTER test_shard_localhost MOVE PARTITION ID '0' TO TABLE destination"
# A table that the initiator does not have may read a restricted table (an `Alias`), and the hosts do not run the query
# as the user. So the initiator does not send the query to them.
function refused_by_initiator()
{
    $CLICKHOUSE_CLIENT --user "${restricted_user}" -q "$1" 2>&1 | grep -o -m1 "does not exist on the initiator" | head -n1
}
refused_by_initiator "ALTER TABLE destination ON CLUSTER test_shard_localhost ATTACH PARTITION ID '0' FROM absent"
refused_by_initiator "ALTER TABLE destination ON CLUSTER test_shard_localhost REPLACE PARTITION ID '0' FROM absent"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM destination"

echo "--- a table without a row policy"
run_as "${restricted_user}" "ALTER TABLE destination ATTACH PARTITION ID '1' FROM plain_source"
$CLICKHOUSE_CLIENT -q "SELECT * FROM destination ORDER BY id"

echo "--- a user whom no row policy restricts"
run_as "${free_user}" "ALTER TABLE destination ATTACH PARTITION ID '0' FROM source"
run_as "${free_user}" "ALTER TABLE destination REPLACE PARTITION ID '1' FROM source"
run_as "${free_user}" "ALTER TABLE source MOVE PARTITION ID '0' TO TABLE destination"
$CLICKHOUSE_CLIENT -q "SELECT * FROM destination ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT * FROM source ORDER BY id"
