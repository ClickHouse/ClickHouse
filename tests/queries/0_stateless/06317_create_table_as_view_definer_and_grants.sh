#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: `ON CLUSTER` is not allowed for a table of a `Replicated` database.

# A new `CREATE TABLE ... AS view(SELECT ...)` is a `CREATE VIEW`: it asks for the `CREATE VIEW` grant, and the view
# reads with the grants of its creator. The refusal of a function without a table engine does not depend on the grants.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
u1="u1_06317_${db}"
u2="u2_06317_${db}"
u3="u3_06317_${db}"

function cleanup()
{
    # The views first: a definer cannot be dropped while a view names it.
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${db}.g1"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${db}.g5"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${db}.g6"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${db}.g7"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${db}.src"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${u1}, ${u2}, ${u3}"
}
cleanup
trap cleanup EXIT

function show_definition()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT create_table_query FROM system.tables
        WHERE database = currentDatabase() AND name = '$1' FORMAT TSVRaw
    " | sed -e "s/${u1}/u1/g" -e "s/${db}/db/g"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${db}.src (x UInt32) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}.src VALUES (1), (2);

    CREATE USER ${u1} NOT IDENTIFIED;
    CREATE USER ${u2} NOT IDENTIFIED;
    CREATE USER ${u3} NOT IDENTIFIED;
    GRANT SELECT ON ${db}.src TO ${u1};
    GRANT SELECT ON ${db}.g1 TO ${u2};
"

echo "--- G1: the query asks for CREATE VIEW"
out=$($CLICKHOUSE_CLIENT --user "$u1" -q "CREATE TABLE ${db}.g1 AS view(SELECT x FROM ${db}.src)" 2>&1)
echo "$out" | grep -o -m1 "ACCESS_DENIED"
echo "$out" | grep -o -m1 "grant CREATE VIEW"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE ${db}.g1"

echo "--- G2: CREATE VIEW is enough, CREATE TABLE is not needed"
$CLICKHOUSE_CLIENT -q "GRANT CREATE VIEW ON ${db}.* TO ${u1}"
$CLICKHOUSE_CLIENT --user "$u1" -q "CREATE TABLE ${db}.g1 AS view(SELECT x FROM ${db}.src)"
show_definition g1

echo "--- G3: a reader without a grant on the source"
$CLICKHOUSE_CLIENT --user "$u2" -q "SELECT count() FROM ${db}.g1"

echo "--- G4: the definer loses its grant on the source"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${db}.src FROM ${u1}"
$CLICKHOUSE_CLIENT --user "$u2" -q "SELECT count() FROM ${db}.g1" 2>&1 | grep -o -m1 "ACCESS_DENIED"

echo "--- G5: the creator has no grant on the source"
$CLICKHOUSE_CLIENT --user "$u1" -q "CREATE TABLE ${db}.g5 AS view(SELECT x FROM ${db}.src)" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE ${db}.g5"

echo "--- G6: ON CLUSTER"
$CLICKHOUSE_CLIENT -q "
    GRANT SELECT ON ${db}.src TO ${u1};
    GRANT CLUSTER ON *.* TO ${u1};
"
$CLICKHOUSE_CLIENT --user "$u1" --distributed_ddl_output_mode=none -q "
    CREATE TABLE ${db}.g6 ON CLUSTER test_shard_localhost AS view(SELECT x FROM ${db}.src)
"
show_definition g6

echo "--- G7: a function without a table engine, a user without grants"
$CLICKHOUSE_CLIENT --user "$u3" -q "CREATE TABLE ${db}.g7 AS numbers(3)" 2>&1 \
    | grep -o -m1 -E "SUPPORT_IS_DISABLED|ACCESS_DENIED"
