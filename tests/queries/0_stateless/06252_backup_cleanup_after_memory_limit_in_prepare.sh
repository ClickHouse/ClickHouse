#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: needs failpoints, which are only available in a full build.
# no-parallel: the failpoint is server wide, so it would make backups of concurrent tests fail.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A BACKUP that hits the memory limit while the backup coordination assigns the data files must still remove
# everything it has written, its lock file included. The cleanup lists the files to remove through the same
# assignment, so it must start from scratch and must not hit the memory limit itself.
# `backup_coordination_prepare_memory_limit_exceeded` behaves like the memory limit check of that assignment.

backup_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
backups_disk_path=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'backups'")

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t SELECT number, toString(number) FROM numbers(100);
    SYSTEM ENABLE FAILPOINT backup_coordination_prepare_memory_limit_exceeded"

$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO Disk('backups', '$backup_name')" 2>&1 | grep -o -m1 "MEMORY_LIMIT_EXCEEDED"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT backup_coordination_prepare_memory_limit_exceeded"

echo "files left: $(find "${backups_disk_path}${backup_name}" -type f 2>/dev/null | wc -l)"

# The destination is free again, and the files of a backup are counted where it writes them.
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO Disk('backups', '$backup_name')" | grep -o "BACKUP_CREATED"
echo "files after a successful backup: $([ "$(find "${backups_disk_path}${backup_name}" -type f | wc -l)" -gt 0 ] && echo yes || echo no)"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
