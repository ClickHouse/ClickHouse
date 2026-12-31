#!/usr/bin/env bash
# Tags: zookeeper

# A lightweight `UPDATE` reads its subqueries with the row policies of the user. But in a `Replicated` database
# the other replicas replay the entry without the user, so their subqueries read all the rows of a restricted
# table. Such an update is refused in the initiator's own run of the entry, so the other replicas do not run it.
# (Replicas of one database on one server would share the UUIDs of the tables, so the test has a single replica:
# what is checked is that the initiator refuses the entry.)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"
rdb="${CLICKHOUSE_DATABASE}_rdb"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_DATABASE}/rdb"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.restricted"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${restricted_user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${rdb} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.restricted"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64, tenant String, secret String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO restricted VALUES (1, 'a', 'visible'), (2, 'b', 'hidden');
    CREATE DATABASE ${rdb} ENGINE = Replicated('${zk_path}', 'shard1', 'replica1');
"

$CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "
    CREATE TABLE ${rdb}.target (id UInt64, value String) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${rdb}.target VALUES (1, 'init'), (2, 'init'), (3, 'init')"

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${restricted_user} IDENTIFIED WITH no_password;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.restricted TO ${restricted_user};
    GRANT SELECT, ALTER UPDATE ON ${rdb}.* TO ${restricted_user};
    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.restricted USING tenant = 'a' TO ${restricted_user};
"

# Prints the name of the error, if any.
function run_as_restricted()
{
    $CLICKHOUSE_CLIENT --user "${restricted_user}" --enable_lightweight_update 1 --allow_nondeterministic_mutations 1 \
        --distributed_ddl_output_mode none -q "$1" 2>&1 \
        | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

echo "--- the subqueries read a restricted table"
run_as_restricted "UPDATE ${rdb}.target SET value = (SELECT arrayStringConcat(arraySort(groupArray(secret)), '|') FROM ${CLICKHOUSE_DATABASE}.restricted) WHERE id = 1"
run_as_restricted "UPDATE ${rdb}.target SET value = 'changed' WHERE id IN (SELECT id FROM ${CLICKHOUSE_DATABASE}.restricted WHERE secret = 'hidden')"

# The same as `ALTER TABLE ... UPDATE` executed as a lightweight update.
run_as_restricted "ALTER TABLE ${rdb}.target UPDATE value = (SELECT arrayStringConcat(arraySort(groupArray(secret)), '|') FROM ${CLICKHOUSE_DATABASE}.restricted) WHERE id = 2 SETTINGS alter_update_mode = 'lightweight_force'"
run_as_restricted "ALTER TABLE ${rdb}.target UPDATE value = 'changed' WHERE id IN (SELECT id FROM ${CLICKHOUSE_DATABASE}.restricted WHERE secret = 'hidden') SETTINGS alter_update_mode = 'lightweight'"

echo "--- the subqueries do not read a restricted table"
run_as_restricted "UPDATE ${rdb}.target SET value = (SELECT toString(count()) FROM numbers(3)) WHERE id = 3"
run_as_restricted "ALTER TABLE ${rdb}.target UPDATE value = (SELECT toString(count()) FROM numbers(2)) WHERE id = 2 SETTINGS alter_update_mode = 'lightweight_force'"

$CLICKHOUSE_CLIENT -q "SELECT * FROM ${rdb}.target ORDER BY id"
