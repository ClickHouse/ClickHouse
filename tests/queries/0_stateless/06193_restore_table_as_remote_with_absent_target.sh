#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: BACKUP and RESTORE are not available in the fast test.

# A table created with `CREATE TABLE ... AS remote(...)` over a table function on a local shard is restored from
# a backup that has its columns also when what the function reads is absent, as a table of the `Remote` engine is.
# The access of the user who restores the table is still checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup_name="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

# Prints the status of the restore, or the name of the error.
# A restore that forgives the failure of the analysis logs it as a warning, which is not a part of the result.
function restore()
{
    $CLICKHOUSE_CLIENT --server_logs_file=/dev/null "${@:2}" -q "RESTORE TABLE $1 FROM ${backup_name} SETTINGS structure_only = 1" 2>&1 \
        | grep -o -m1 -E "RESTORED|\([A-Z][A-Z_0-9]+\)" | head -n1
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE target (s String) ENGINE = Memory;
    INSERT INTO target VALUES ('hidden');
    CREATE TABLE over_merge (s String) AS remote('127.0.0.1', merge(currentDatabase(), '^target\$'));
    CREATE TABLE over_view (s String) AS remote('127.0.0.1', view(SELECT s FROM ${CLICKHOUSE_DATABASE}.target));
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE over_merge, TABLE over_view TO ${backup_name} SETTINGS structure_only = 1" | cut -f2

echo "--- the table that the function reads is absent"
$CLICKHOUSE_CLIENT -q "DROP TABLE over_merge; DROP TABLE over_view; DROP TABLE target"
restore over_merge
restore over_view
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"

echo "--- the user may not read what the function reads"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE over_merge;
    DROP TABLE over_view;
    CREATE TABLE target (s String) ENGINE = Memory;
    INSERT INTO target VALUES ('hidden');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.over_merge TO ${user};
    GRANT CREATE TABLE, INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.over_view TO ${user};
    GRANT TABLE ENGINE ON Distributed TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
    GRANT READ ON DISK TO ${user};
"
restore over_view --user "${user}"
# `merge` does not show the user a table that it may not read, so for the user the table is absent,
# and the restored table cannot be read by it.
restore over_merge --user "${user}"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM over_merge" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM over_merge SETTINGS prefer_localhost_replica = 0" 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1

$CLICKHOUSE_CLIENT -q "DROP TABLE over_merge; DROP TABLE target"
