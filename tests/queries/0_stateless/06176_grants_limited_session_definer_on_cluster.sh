#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag zookeeper: `ON CLUSTER` queries use the distributed DDL queue.
# Tag no-replicated-database: the test relies on grants on the current database, and CREATE USER is executed on all the replicas

# The hosts of `ON CLUSTER` run without the user, so the initiator must require `SET DEFINER` from a session limited by the
# GRANTS clause of its credential that makes its own user the definer of a view, as `CREATE` and `RESTORE` do locally.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="u_06176_${CLICKHOUSE_DATABASE}"
backup="Disk('backups', '06176_${CLICKHOUSE_DATABASE}')"
cluster="ON CLUSTER test_shard_localhost"

function admin()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$1"
}

function login()
{
    local password=$1
    shift
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&password=${password}&distributed_ddl_output_mode=none" -d "$@"
}

function login_expect_error()
{
    local password=$1
    local error=$2
    shift 2
    login "$password" "$@" 2>&1 | grep -m1 -o "$error" | head -n 1
}

function cleanup()
{
    # The user cannot be dropped while it is the definer of a view.
    admin "DROP TABLE IF EXISTS ${db}.v_full, ${db}.v_named, ${db}.v_current, ${db}.v_restored, ${db}.secret"
    admin "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

cleanup
admin "CREATE TABLE ${db}.secret (s String) ENGINE = MergeTree ORDER BY s"
admin "INSERT INTO ${db}.secret VALUES ('hidden')"
admin "CREATE USER ${user} IDENTIFIED WITH plaintext_password BY 'full',
    plaintext_password BY 'token' GRANTS (CREATE VIEW ON ${db}.*, SELECT ON ${db}.v_full, CLUSTER ON *.*, READ ON DISK),
    plaintext_password BY 'definer' GRANTS (CREATE VIEW ON ${db}.*, SELECT ON ${db}.secret, CLUSTER ON *.*, READ ON DISK, SET DEFINER ON ${user})"
admin "GRANT SELECT, CREATE VIEW ON ${db}.* TO ${user}"
admin "GRANT CLUSTER ON *.*, READ ON DISK, SET DEFINER ON ${user} TO ${user}"

echo "-- The unlimited credential makes its own user the definer of a view on the cluster without any grant"
login "full" "CREATE VIEW ${db}.v_full ${cluster} (s String) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT s FROM ${db}.secret"
login "token" "SELECT s FROM ${db}.v_full"

echo "-- A limited session cannot make its own user the definer of a view on the cluster without SET DEFINER"
login_expect_error "token" "SET DEFINER" "CREATE VIEW ${db}.v_named ${cluster} (s String) DEFINER = ${user} SQL SECURITY DEFINER AS SELECT s FROM ${db}.secret"
login_expect_error "token" "SET DEFINER" "CREATE VIEW ${db}.v_current ${cluster} (s String) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT s FROM ${db}.secret"

echo "-- A limited session cannot restore such a view on the cluster without SET DEFINER"
admin "BACKUP TABLE ${db}.v_full TO ${backup} FORMAT Null"
login_expect_error "token" "SET DEFINER" "RESTORE TABLE ${db}.v_full AS ${db}.v_restored ${cluster} FROM ${backup} FORMAT Null"

echo "-- The refused statements created nothing"
admin "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE 'v\\_%' ORDER BY name"

echo "-- A limited session that lists SET DEFINER on its own user can do both"
login "definer" "CREATE VIEW ${db}.v_current ${cluster} (s String) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT s FROM ${db}.secret"
login "definer" "RESTORE TABLE ${db}.v_full AS ${db}.v_restored ${cluster} FROM ${backup} FORMAT Null"
admin "SELECT name, match(create_table_query, 'DEFINER = ${user} SQL SECURITY DEFINER') FROM system.tables WHERE database = '${db}' AND name IN ('v_current', 'v_restored') ORDER BY name"
