#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: custom disks are not configured in fasttest
# Tag no-replicated-database: creates a user
# Tag no-shared-merge-tree: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ALTER` through an `Alias` table is checked against its target, and that check may create a custom disk defined
# inline with `disk(...)`. Without the `ALTER` grant on the target, the `ALTER` must be refused without creating the disk.

user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="${CLICKHOUSE_TEST_UNIQUE_NAME}_disk"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE target (x UInt8) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE alias_tbl ENGINE = Alias(currentDatabase(), target);
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT ALTER ON ${CLICKHOUSE_DATABASE}.alias_tbl TO ${user};"

query="ALTER TABLE alias_tbl MODIFY SETTING disk = disk(name = '${disk}', type = 'local', path = '${CLICKHOUSE_DISKS_FILES}/${disk}/')"

echo "without the grant on the target"
$CLICKHOUSE_CLIENT --user "${user}" -q "$query" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT -q "SELECT 'disks', count() FROM system.disks WHERE name = '${disk}'"

# An `ALTER` through an alias checks the whole `ALTER` group on the target (see `03636_storage_alias_access_rights`).
# With it, the check of the target goes on and refuses the new disk, because it is not in the old storage policy.
echo "with the grant on the target"
$CLICKHOUSE_CLIENT -q "GRANT CURRENT GRANTS ON *.* TO ${user}"
$CLICKHOUSE_CLIENT --user "${user}" -q "$query" 2>&1 | grep -o -m1 "shall contain disks of the old storage policy"
$CLICKHOUSE_CLIENT -q "SELECT 'disks', count() FROM system.disks WHERE name = '${disk}'"

$CLICKHOUSE_CLIENT -q "DROP TABLE alias_tbl; DROP TABLE target SYNC;"
$CLICKHOUSE_CLIENT -q "SELECT 'disks after drop', count() FROM system.disks WHERE name = '${disk}'"
