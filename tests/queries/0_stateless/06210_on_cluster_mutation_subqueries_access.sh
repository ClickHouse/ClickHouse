#!/usr/bin/env bash
# Tags: zookeeper

# The hosts of `ON CLUSTER` can run a mutation without the user, so the initiator checks that the user may read
# the tables that the subqueries of `UPDATE` / `DELETE` read, as the same mutation without `ON CLUSTER` does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
atomic="${CLICKHOUSE_DATABASE}_atomic"
replicated="${CLICKHOUSE_DATABASE}_replicated"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${atomic} SYNC;
        DROP DATABASE IF EXISTS ${replicated} SYNC;"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "
    CREATE DATABASE ${atomic} ENGINE = Atomic;
    CREATE DATABASE ${replicated} ENGINE = Replicated('/clickhouse/databases/${CLICKHOUSE_TEST_UNIQUE_NAME}', 's', 'r');

    CREATE TABLE ${atomic}.dst (s String, v String) ENGINE = MergeTree ORDER BY s
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO ${atomic}.dst VALUES ('a', ''), ('top-secret', ''), ('public', '');
    CREATE TABLE ${atomic}.secret (x String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${atomic}.secret VALUES ('top-secret');
    CREATE TABLE ${atomic}.secret_set (x String) ENGINE = Set;
    INSERT INTO ${atomic}.secret_set VALUES ('top-secret');
    CREATE TABLE ${atomic}.granted (x String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${atomic}.granted VALUES ('public');
    CREATE TABLE ${replicated}.rdst (s String, v String) ENGINE = ReplicatedMergeTree ORDER BY s;
    INSERT INTO ${replicated}.rdst VALUES ('a', '');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT ALTER UPDATE, ALTER DELETE, SELECT ON ${atomic}.dst TO ${user};
    GRANT SELECT ON ${atomic}.granted TO ${user};
    GRANT ALTER UPDATE, SELECT ON ${replicated}.rdst TO ${user};
    GRANT CLUSTER, CREATE TEMPORARY TABLE ON *.* TO ${user};
    GRANT TABLE ENGINE ON Memory TO ${user};
"

# Prints OK, or the name of the error.
function as_user()
{
    local output
    if output=$($CLICKHOUSE_CLIENT --user "${user}" --distributed_ddl_output_mode=throw -q "$1" 2>&1)
    then
        echo "OK"
    else
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED|UNKNOWN_TABLE" | head -n1
    fi
}

# Whether the value of the protected table got into `dst`, and whether its row in `dst` is still there.
function check_dst()
{
    $CLICKHOUSE_CLIENT -q "SELECT 'canary in v:', countIf(position(v, 'top-secret') > 0), 'canary row:', countIf(s = 'top-secret') FROM ${atomic}.dst"
}

echo "--- the protected table and the same mutation without ON CLUSTER"
as_user "SELECT * FROM ${atomic}.secret"
as_user "ALTER TABLE ${atomic}.dst UPDATE v = (SELECT any(x) FROM secret) WHERE 1 SETTINGS mutations_sync = 2"
check_dst

echo "--- ON CLUSTER"
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost UPDATE v = (SELECT any(x) FROM secret) WHERE 1 SETTINGS mutations_sync = 2"
check_dst
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost DELETE WHERE s IN (SELECT x FROM secret) SETTINGS mutations_sync = 2"
check_dst
as_user "DELETE FROM ${atomic}.dst ON CLUSTER test_shard_localhost WHERE s IN (SELECT x FROM secret)"
check_dst
as_user "UPDATE ${atomic}.dst ON CLUSTER test_shard_localhost SET v = (SELECT any(x) FROM secret) WHERE 1"
check_dst
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost DELETE WHERE s IN secret SETTINGS mutations_sync = 2"
check_dst
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost UPDATE v = (SELECT any(x) FROM granted WHERE x NOT IN (SELECT x FROM secret)) WHERE 1 SETTINGS mutations_sync = 2"
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost DELETE WHERE s IN secret_set SETTINGS mutations_sync = 2"
check_dst

echo "--- a temporary table of the session does not stand for the table that the host reads"
as_user "CREATE TEMPORARY TABLE secret (x String); INSERT INTO secret VALUES ('harmless'); SELECT * FROM secret"
as_user "CREATE TEMPORARY TABLE secret (x String); INSERT INTO secret VALUES ('harmless');
    ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost UPDATE v = (SELECT any(x) FROM secret) WHERE 1 SETTINGS mutations_sync = 2"
check_dst

echo "--- a table of a Replicated database"
as_user "ALTER TABLE ${replicated}.rdst ON CLUSTER test_shard_localhost UPDATE v = (SELECT any(x) FROM ${atomic}.secret) WHERE 1
    SETTINGS allow_nondeterministic_mutations = 1, mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT 'canary in v:', countIf(position(v, 'top-secret') > 0) FROM ${replicated}.rdst"

echo "--- the tables that the user may read"
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost UPDATE v = (SELECT any(x) FROM granted) WHERE s = 'a' SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT v FROM ${atomic}.dst WHERE s = 'a'"
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost UPDATE v = 'plain' WHERE s = 'a' SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT v FROM ${atomic}.dst WHERE s = 'a'"
as_user "ALTER TABLE ${atomic}.dst ON CLUSTER test_shard_localhost DELETE WHERE s IN (SELECT x FROM granted) SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT -q "SELECT s FROM ${atomic}.dst ORDER BY s"
