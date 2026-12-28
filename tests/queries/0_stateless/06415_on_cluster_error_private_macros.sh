#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The error for a cluster that does not exist shows the value of a macro in the cluster name only if the user can read it
# with `getMacro`, and the name as written otherwise. In the test config `test` and `default_path_test` are private macros
# and `shard` is a public one. The value of `default_path_test` cannot be expanded in a cluster name.

user_name="${CLICKHOUSE_DATABASE}_user_on_cluster"
backup_name="Disk('backups', '${CLICKHOUSE_DATABASE}_on_cluster')"
$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user_name;
CREATE USER $user_name;
GRANT CREATE TABLE, BACKUP, INSERT ON ${CLICKHOUSE_DATABASE}.* TO $user_name;
GRANT TABLE ENGINE ON Memory TO $user_name;
GRANT CLUSTER ON *.* TO $user_name;
"

function cluster_error()
{
    $CLICKHOUSE_CLIENT --user "$user_name" --send_logs_level debug -q "$1" 2>&1 \
        | grep -o -E "Hello, world!|/clickhouse/tables/|Requested cluster '[^']*' not found|Cannot expand the macros in the cluster name '[^']*'" | sort -u
}

function cluster_errors()
{
    cluster_error "DROP TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER '{test}'"
    cluster_error "CREATE TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER '{test}' (x UInt8) ENGINE = Memory"
    cluster_error "BACKUP TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER '{test}' TO $backup_name"
    cluster_error "RESTORE TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER '{test}' FROM $backup_name"
    cluster_error "DROP TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER '{shard}'"
    cluster_error "DROP TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER '{default_path_test}'"
}

echo "--- no grant on system.macros"
cluster_errors

echo "--- grant on system.macros"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.macros TO $user_name"
cluster_errors

$CLICKHOUSE_CLIENT -q "DROP USER $user_name"
