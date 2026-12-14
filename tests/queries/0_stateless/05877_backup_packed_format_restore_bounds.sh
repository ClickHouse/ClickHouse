#!/usr/bin/env bash
# Tags: no-fasttest
# ^ backups need a running server with a configured 'backups' disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# backup_use_packed_format bounds what a restore holds at once: downloaded packs and the read buffer of a member.

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"

checksum() { ${CLICKHOUSE_CLIENT} --query "SELECT sum(cityHash64(*)) FROM $1"; }

# min_bytes_for_full_part_storage=0 keeps a part one file per column: packed part storage would put the whole part
# in a single data.packed file, leaving one data file to pack and nothing to deduplicate.
part_settings="min_bytes_for_wide_part=0, min_bytes_for_full_part_storage=0"
small_create="CREATE TABLE t (a UInt64, s String) ENGINE=MergeTree ORDER BY a SETTINGS $part_settings"
small_insert="INSERT INTO t SELECT number, toString(number) FROM numbers(50)"

# Case 8: a pack is released after its last expected read, so the temporary data limit bounds the packs held at once,
# not the whole backup. The limit is the total pack size minus one byte: without the release the last download fails.
# Files are read one at a time in packing (name) order, so with 4+ packs one is released before the last download.
${CLICKHOUSE_CLIENT} -m --query "DROP TABLE IF EXISTS t; $small_create"
${CLICKHOUSE_CLIENT} --query "$small_insert"
before=$(checksum t)
${CLICKHOUSE_CLIENT} --query "BACKUP TABLE t TO Disk('disk_s3_plain_rewritable_03517', '${name}_8')
    SETTINGS backup_use_packed_format=1, backup_pack_size=150, backup_pack_min_size=150" | grep -o BACKUP_CREATED
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
${CLICKHOUSE_CLIENT} --query_id "${name}_8_unlimited" --format Null \
    --query "RESTORE TABLE t FROM Disk('disk_s3_plain_rewritable_03517', '${name}_8')"
read -r npacks packs_size < <(${CLICKHOUSE_CLIENT} -m --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['BackupPackDownloads'], ProfileEvents['BackupPackDownloadBytes']
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND query_id = '${name}_8_unlimited'")
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
${CLICKHOUSE_CLIENT} --query_id "${name}_8" --max_temporary_data_on_disk_size_for_query $((packs_size - 1)) \
    --query "RESTORE TABLE t FROM Disk('disk_s3_plain_rewritable_03517', '${name}_8')" | grep -o RESTORED
after=$(checksum t)
if [ "$before" = "$after" ]; then echo "released packs identical"; else echo "released packs MISMATCH $before != $after"; fi
${CLICKHOUSE_CLIENT} -m --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'released packs all downloaded', $npacks >= 4, ProfileEvents['BackupPackDownloads'] = $npacks
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND query_id = '${name}_8'"

# Case 9: a member of a downloaded pack is read through a buffer of the query's read buffer size, not of the member's
# size, so a 24 MiB member restores under an 8 MiB memory limit.
# The table stays on the local disk: object storage holds a file of this size whole for a single-part upload.
${CLICKHOUSE_CLIENT} -m --query "DROP TABLE IF EXISTS t; CREATE TABLE t (s String) ENGINE=MergeTree ORDER BY tuple() SETTINGS $part_settings, storage_policy = 'default'"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t SELECT randomString(1048576) FROM numbers(24)"
before=$(checksum t)
${CLICKHOUSE_CLIENT} --query "BACKUP TABLE t TO Disk('disk_s3_plain_rewritable_03517', '${name}_9')
    SETTINGS backup_use_packed_format=1, backup_pack_min_size=33554432, backup_pack_size=33554432" | grep -o BACKUP_CREATED
${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
${CLICKHOUSE_CLIENT} --query_id "${name}_9" --query "RESTORE TABLE t FROM Disk('disk_s3_plain_rewritable_03517', '${name}_9')
    SETTINGS max_memory_usage=8388608, max_read_buffer_size=1048576" | grep -o RESTORED
after=$(checksum t)
if [ "$before" = "$after" ]; then echo "large member identical"; else echo "large member MISMATCH $before != $after"; fi
${CLICKHOUSE_CLIENT} -m --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'large member downloads packs', ProfileEvents['BackupPackDownloads'] > 0
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND query_id = '${name}_9'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t"
