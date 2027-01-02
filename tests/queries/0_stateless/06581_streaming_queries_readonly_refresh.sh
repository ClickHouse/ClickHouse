#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# The writer and the read-only table share one `plain_rewritable` directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

set -e

disk_path="${CLICKHOUSE_DISKS_FILES}/06581/${CLICKHOUSE_DATABASE}/"
reader_disk="06581_reader_${CLICKHOUSE_DATABASE}"
table_def="(p UInt8, x UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY x
    SETTINGS table_disk = true, $STREAMING_TABLE_SETTINGS"
disk_def="type = object_storage, object_storage_type = local, metadata_type = plain_rewritable, path = '$disk_path'"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE writer $table_def,
        disk = disk(name = 06581_writer_${CLICKHOUSE_DATABASE}, $disk_def, metadata_snapshot_write_delay_ms = 0);
    INSERT INTO writer VALUES (0, 1);
    CREATE TABLE reader $table_def,
        disk = disk(name = $reader_disk, $disk_def, readonly = true);
    INSERT INTO writer VALUES (1, 11), (1, 12);
"

# Resume after 11. The reader has not discovered partition 1 yet.
block=$($CLICKHOUSE_CLIENT -q "SELECT _block_number FROM writer WHERE x = 11")
exec {stream}< <(exec $STREAMING_CLIENT --max_streams_for_merge_tree_reading=1 -q "
    SELECT x FROM reader STREAM CURSOR {'1': {'block_number': $block, 'block_offset': 0}} LIMIT 3")
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT

read_row()
{
    IFS= read -r -t 60 row <&"$stream"
    echo "$row"
}

# Wait for the first snapshot so the same stream must pick up both refreshes.
read_row
$CLICKHOUSE_CLIENT -q "SYSTEM RESTART DISK $reader_disk"
read_row

# The next refresh sees one merged part containing both old and new rows.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO writer VALUES (1, 13);
    OPTIMIZE TABLE writer PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 0;
    SYSTEM RESTART DISK $reader_disk;
"
read_row
wait "$pid"
trap - EXIT

$CLICKHOUSE_CLIENT -q "DROP TABLE reader SYNC; DROP TABLE writer SYNC"
