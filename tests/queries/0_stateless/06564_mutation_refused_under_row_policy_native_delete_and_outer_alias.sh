#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: `KeeperMap`

# 1. A `DELETE ... ON CLUSTER` of a table that deletes by itself (`KeeperMap`) is executed locally, not on the hosts,
#    so the row policies of the user are checked for it as for a `DELETE` without `ON CLUSTER`.
# 2. The subqueries of a mutation, which are checked by the initiator when the query is executed elsewhere without the
#    user, may use an alias defined outside of them. The check resolves it as the mutation does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"
rdb="${CLICKHOUSE_DATABASE}_rdb"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_DATABASE}/rdb"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.restricted"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_kv_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.kv"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_kv_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.kv"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${restricted_user}"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.kv SYNC"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${rdb} SYNC"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.dst"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.restricted"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE restricted (id UInt64) ENGINE = Memory;
    INSERT INTO restricted VALUES (1), (2);
    CREATE TABLE kv (id UInt64, secret String) ENGINE = KeeperMap('/' || currentDatabase() || '/06449_kv') PRIMARY KEY id;
    INSERT INTO kv VALUES (1, 'visible'), (2, 'hidden');
    CREATE TABLE dst (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO dst VALUES (1, 'init');
    CREATE DATABASE ${rdb} ENGINE = Replicated('${zk_path}', 'shard1', 'replica1');
"

$CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "
    CREATE TABLE ${rdb}.target (id UInt64, value String) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${rdb}.target VALUES (1, 'init')"

$CLICKHOUSE_CLIENT -q "
    CREATE USER ${restricted_user} IDENTIFIED WITH no_password;
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON ${CLICKHOUSE_DATABASE}.* TO ${restricted_user};
    GRANT SELECT, ALTER UPDATE ON ${rdb}.* TO ${restricted_user};
    GRANT CLUSTER ON *.* TO ${restricted_user};
    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.restricted USING id = 1 TO ${restricted_user};
    CREATE ROW POLICY policy_kv_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.kv USING id = 1 TO ${restricted_user};
    CREATE ROW POLICY policy_kv_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.kv USING 1 TO CURRENT_USER;
"

# Prints the name of the error, if any.
function run_as_restricted()
{
    $CLICKHOUSE_CLIENT --user "${restricted_user}" --mutations_sync 2 --enable_lightweight_update 1 \
        --distributed_ddl_output_mode none -q "$1" 2>&1 \
        | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

echo "--- a table that deletes by itself, with ON CLUSTER"
run_as_restricted "DELETE FROM kv WHERE id = 2"
run_as_restricted "DELETE FROM kv ON CLUSTER nonexistent_cluster WHERE id = 2"
run_as_restricted "DELETE FROM kv ON CLUSTER test_shard_localhost WHERE id = 2"
$CLICKHOUSE_CLIENT -q "SELECT * FROM kv ORDER BY id"

echo "--- a subquery uses an alias defined outside of it"
run_as_restricted "ALTER TABLE dst ON CLUSTER test_shard_localhost UPDATE value = 'on cluster' WHERE (1 AS a) IN (SELECT number FROM numbers(2) WHERE number = a) SETTINGS alter_update_mode = 'heavy'"
$CLICKHOUSE_CLIENT -q "SELECT * FROM dst ORDER BY id"
run_as_restricted "UPDATE ${rdb}.target SET value = 'replicated' WHERE (1 AS a) IN (SELECT number FROM numbers(2) WHERE number = a)"
run_as_restricted "ALTER TABLE ${rdb}.target UPDATE value = 'replicated alter' WHERE (1 AS a) IN (SELECT number FROM numbers(2) WHERE number = a) SETTINGS alter_update_mode = 'lightweight_force'"
$CLICKHOUSE_CLIENT -q "SELECT * FROM ${rdb}.target ORDER BY id"

echo "--- a subquery with an alias defined outside of it reads a restricted table"
run_as_restricted "ALTER TABLE dst ON CLUSTER test_shard_localhost UPDATE value = 'changed' WHERE (2 AS a) IN (SELECT id FROM ${CLICKHOUSE_DATABASE}.restricted WHERE id = a) SETTINGS alter_update_mode = 'heavy'"
run_as_restricted "UPDATE ${rdb}.target SET value = 'changed' WHERE (2 AS a) IN (SELECT id FROM ${CLICKHOUSE_DATABASE}.restricted WHERE id = a)"
$CLICKHOUSE_CLIENT -q "SELECT * FROM dst ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT * FROM ${rdb}.target ORDER BY id"
