#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: `ON CLUSTER` needs distributed DDL

# The hosts of an `ON CLUSTER` mutation expand the `ALIAS` columns of the mutated table without the initiating user.
# A condition over an `ALIAS` column that reads a `Set` table restricted for the user by a row policy must be refused
# by the initiator, as it is for the same mutation without `ON CLUSTER`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

restricted_user="u_restricted_${CLICKHOUSE_DATABASE}"
free_user="u_free_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.ids"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS policy_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.ids"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${restricted_user}, ${free_user}"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.dst"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.ids"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ids (id UInt64) ENGINE = Set;
    INSERT INTO ids VALUES (1), (2);
    CREATE TABLE dst (id UInt64, marker UInt64, allowed UInt8 ALIAS id IN ${CLICKHOUSE_DATABASE}.ids) ENGINE = MergeTree ORDER BY id;
    INSERT INTO dst (id, marker) VALUES (1, 0), (2, 0);

    CREATE USER ${restricted_user}, ${free_user} IDENTIFIED WITH no_password;
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON ${CLICKHOUSE_DATABASE}.* TO ${restricted_user}, ${free_user};
    GRANT CLUSTER ON *.* TO ${restricted_user}, ${free_user};

    CREATE ROW POLICY policy_${CLICKHOUSE_DATABASE} ON ids USING id = 1 TO ${restricted_user};
    CREATE ROW POLICY policy_all_${CLICKHOUSE_DATABASE} ON ids USING 1 TO ${free_user}, CURRENT_USER;
"

function run_as()
{
    local user=$1
    local query=$2
    $CLICKHOUSE_CLIENT --user "$user" --distributed_ddl_output_mode none --mutations_sync 2 -q "$query" 2>&1 \
        | grep -o -m1 'ACCESS_DENIED' || echo 'OK'
}

echo "--- restricted user"
run_as "${restricted_user}" "ALTER TABLE dst UPDATE marker = 1 WHERE allowed SETTINGS alter_update_mode = 'heavy'"
run_as "${restricted_user}" "ALTER TABLE dst ON CLUSTER test_shard_localhost UPDATE marker = 1 WHERE allowed SETTINGS alter_update_mode = 'heavy'"
run_as "${restricted_user}" "ALTER TABLE dst ON CLUSTER test_shard_localhost DELETE WHERE allowed"
run_as "${restricted_user}" "DELETE FROM dst ON CLUSTER test_shard_localhost WHERE allowed"
$CLICKHOUSE_CLIENT -q "SELECT id, marker FROM dst ORDER BY id"

echo "--- user without restriction"
run_as "${free_user}" "ALTER TABLE dst ON CLUSTER test_shard_localhost UPDATE marker = 1 WHERE allowed SETTINGS alter_update_mode = 'heavy'"
$CLICKHOUSE_CLIENT -q "SELECT id, marker FROM dst ORDER BY id"
