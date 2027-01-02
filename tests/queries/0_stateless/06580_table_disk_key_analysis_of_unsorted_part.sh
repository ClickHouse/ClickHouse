#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: creates custom object-storage disks
# Tag no-replicated-database: every replica would run the CREATE and mount the same disk root
# Tag no-shared-merge-tree: the parts found under the root are not the part set SharedMergeTree reads

# A `table_disk` table can mount parts that were written with another sorting key. The primary key analysis
# of such a part must report INCORRECT_DATA, not fail the assertion in `KeyCondition::checkInRange`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# force_primary_key_reverse_order flips the declared directions, so the reader would no longer disagree with the part
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

disk_path="${CLICKHOUSE_DISKS_FILES}/06580/${CLICKHOUSE_DATABASE}/"

# index_granularity_bytes is pinned to keep adaptive granularity: the last mark then has a primary key value.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE writer (key Int32, val UInt32) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = true, index_granularity_bytes = 10485760,
  disk = disk(name = 06580_writer_${CLICKHOUSE_DATABASE}, type = object_storage, object_storage_type = local,
              metadata_type = plain_rewritable, metadata_snapshot_write_delay_ms = 0, path = '${disk_path}');

SYSTEM STOP MERGES writer;
INSERT INTO writer SELECT number, number FROM numbers(100);

CREATE TABLE reader_desc (key Int32, val UInt32) ENGINE = MergeTree ORDER BY key DESC
SETTINGS table_disk = true,
  disk = disk(name = 06580_reader_desc_${CLICKHOUSE_DATABASE}, read_only = true, type = object_storage,
              object_storage_type = local, metadata_type = plain_rewritable, path = '${disk_path}');

CREATE TABLE reader_asc (key Int32, val UInt32) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = true,
  disk = disk(name = 06580_reader_asc_${CLICKHOUSE_DATABASE}, read_only = true, type = object_storage,
              object_storage_type = local, metadata_type = plain_rewritable, path = '${disk_path}');
"

read_by_key()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT sum(val) FROM $1 WHERE key >= 10 SETTINGS use_lightweight_primary_key_index_analysis = 0"
}

error=$(read_by_key reader_desc 2>&1)
echo "$error" | grep -oE "INCORRECT_DATA" | head -1
echo "$error" | grep -oE "Part all_[0-9_]+ is not sorted by the sorting key declared by this table" | head -1

# Control: the same read of the same root in the order the part was written.
read_by_key reader_asc

${CLICKHOUSE_CLIENT} --query "
DROP TABLE reader_desc;
DROP TABLE reader_asc;
DROP TABLE writer;
"
