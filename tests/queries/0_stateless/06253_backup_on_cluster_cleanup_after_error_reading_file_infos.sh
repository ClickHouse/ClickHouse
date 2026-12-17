#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: needs failpoints, which are only available in a full build.
# no-parallel: the failpoint is server wide, so a concurrent `BACKUP ON CLUSTER` could consume it instead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `BACKUP ON CLUSTER` that fails while its initiator reads the file infos of the hosts from [Zoo]Keeper must still
# remove the data files it has written: the cleanup lists them through the same file infos, so it must read them again
# instead of using what the failed read has left. `backup_coordination_fail_reading_file_infos` fails that read once.

backup_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
backups_disk_path=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'backups'")

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t SELECT number, toString(number) FROM numbers(100);
    SYSTEM ENABLE FAILPOINT backup_coordination_fail_reading_file_infos"

$CLICKHOUSE_CLIENT -q "BACKUP TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER test_shard_localhost TO Disk('backups', '$backup_name')" 2>&1 \
    | grep -o -m1 "FAULT_INJECTED"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT backup_coordination_fail_reading_file_infos"

echo "files left: $(find "${backups_disk_path}${backup_name}" -type f 2>/dev/null | wc -l)"

# The files of a backup are counted where it writes them: with the failpoint disabled, this backup succeeds.
$CLICKHOUSE_CLIENT -q "BACKUP TABLE ${CLICKHOUSE_DATABASE}.t ON CLUSTER test_shard_localhost TO Disk('backups', '$backup_name')" | grep -o -m1 "BACKUP_CREATED"
echo "files after a successful backup: $([ "$(find "${backups_disk_path}${backup_name}" -type f | wc -l)" -gt 0 ] && echo yes || echo no)"
