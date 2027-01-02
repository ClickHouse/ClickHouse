#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# Mutations of a `leader_election` table on a disk with hard links (`enable_hard_links`, the default).
# The links are stored on the object storage, and only the leader of the table adds and removes them, so a hard link
# between two files of the table is a hard link: a mutation links the files that it does not change. A hard link that
# crosses the directory of the table is made as a copy, because the file on the other side is not written under the
# lease of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

# The parts are wide and are not packed into one file, so that a mutation links the files that it does not change.
# The files keep the names of their columns (`replace_long_file_name_to_hash`): the test finds the file of a column
# by its name, and with the randomized `max_file_name_length = 0` every name is a hash. Both tables have it, because
# parts are attached from one to the other.
# The old parts of the `leader_election` table are removed soon, so that the blobs outlive the parts they were written
# for; the ones of the other table are kept, so that the files of a mutated part and of its source exist at the same time.
# The parts are not merged (`max_bytes_to_merge_at_max_space_in_pool`), so that only the mutations of the test replace
# parts: a merge in the background would write and remove blobs while the test looks at them.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;
DROP TABLE IF EXISTS plain;

CREATE TABLE elected (key Int32, value String, extra UInt64) ENGINE = MergeTree ORDER BY key PARTITION BY key % 2
SETTINGS disk = ${disk}, leader_election = 1, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    replace_long_file_name_to_hash = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;

CREATE TABLE plain (key Int32, value String, extra UInt64) ENGINE = MergeTree ORDER BY key PARTITION BY key % 2
SETTINGS disk = ${disk}, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    replace_long_file_name_to_hash = 0, max_bytes_to_merge_at_max_space_in_pool = 1, old_parts_lifetime = 600;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, toString(number), number FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

# The blob of the file of the column `key` in the active part of the partition `1` of the `leader_election` table.
function blob_of_key_column()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT remote_path FROM system.remote_data_paths
        WHERE disk_name = '${disk_name}'
            AND position(local_path, (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'elected')) > 0
            AND endsWith(local_path, '/' || (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active AND partition = '1') || '/key.bin')"
}

# The number of blobs that are linked from more than one file, among the files of a table.
function shared_blobs()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM
        (
            SELECT remote_path FROM system.remote_data_paths
            WHERE disk_name = '${disk_name}'
            GROUP BY remote_path
            HAVING count() > 1 AND countIf(position(local_path, (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = '$1')) > 0) > 0
        )"
}

# The number of blobs that are linked both from a file of a table and from a file outside of it.
function blobs_shared_with_other_directories()
{
    $CLICKHOUSE_CLIENT -q "
        WITH (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = '$1') AS table_uuid
        SELECT count() FROM
        (
            SELECT remote_path FROM system.remote_data_paths
            WHERE disk_name = '${disk_name}'
            GROUP BY remote_path
            HAVING countIf(position(local_path, table_uuid) > 0) > 0 AND countIf(position(local_path, table_uuid) = 0) > 0
        )"
}

# A part that is being removed is not shown in `system.parts` anymore, so this looks at the directories on the disk:
# it waits until the table has no directories other than the ones of its active parts.
function wait_for_removal_of_old_parts()
{
    local table_uuid
    table_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'elected'")
    while clickhouse_test_time_left; do
        [[ $($CLICKHOUSE_CLIENT -q "
            SELECT count() FROM
            (
                SELECT DISTINCT extract(local_path, '${table_uuid}/([^/]+)/') AS directory FROM system.remote_data_paths
                WHERE disk_name = '${disk_name}' AND position(local_path, '${table_uuid}/') > 0
            )
            WHERE directory != '' AND directory NOT IN (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active)") == 0 ]] && break
        sleep 0.5
    done
}

echo '-- update, delete and lightweight delete on the leader'
blob_before_mutation=$(blob_of_key_column)
$CLICKHOUSE_CLIENT -m -q "
INSERT INTO plain SELECT number, toString(number), number FROM numbers(100, 100);

ALTER TABLE elected UPDATE value = concat(value, '!') WHERE key % 3 = 0 SETTINGS mutations_sync = 1;
"
[[ -n "$blob_before_mutation" && $(blob_of_key_column) == "$blob_before_mutation" ]] && echo 'the file of a column that the mutation did not change is a hard link'
$CLICKHOUSE_CLIENT -m -q "
ALTER TABLE elected DELETE WHERE key = 5 SETTINGS mutations_sync = 1;
DELETE FROM elected WHERE key = 6;
SELECT count(), sum(key), countIf(endsWith(value, '!')), sum(extra) FROM elected;
"

echo '-- a part attached from another table, then mutated and cloned by a mutation of another partition'
$CLICKHOUSE_CLIENT -m -q "
ALTER TABLE elected ATTACH PARTITION 0 FROM plain;
ALTER TABLE elected UPDATE extra = extra + 1 WHERE key >= 100 SETTINGS mutations_sync = 1;
ALTER TABLE elected UPDATE extra = 0 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 1;
SELECT count(), sum(key), countIf(endsWith(value, '!')), sum(extra) FROM elected;
SELECT count() FROM elected WHERE NOT ignore(_block_number, _block_offset);
"

echo '-- a part of the table attached to another table'
$CLICKHOUSE_CLIENT -m -q "
ALTER TABLE plain ATTACH PARTITION 1 FROM elected;
SELECT count(), sum(key), sum(extra) FROM plain;
"

echo '-- the files of the table are intact'
$CLICKHOUSE_CLIENT -m -q "
CHECK TABLE elected SETTINGS check_query_single_value_result = 1;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'elected' AND NOT is_done;
"

echo '-- no blob is shared with a file outside of the table, also by the table without leader_election on the same disk'
$CLICKHOUSE_CLIENT -q "ALTER TABLE plain UPDATE extra = extra + 1 WHERE 1 SETTINGS mutations_sync = 1"
blobs_shared_with_other_directories elected
[[ $(shared_blobs plain) -gt 0 ]] && echo 'plain shares blobs'

echo '-- the blobs outlive the source parts'
wait_for_removal_of_old_parts
shared_blobs elected
$CLICKHOUSE_CLIENT -m -q "
CHECK TABLE elected SETTINGS check_query_single_value_result = 1;
SELECT count(), sum(key), countIf(endsWith(value, '!')), sum(extra) FROM elected;
"

echo '-- a mutation links the blobs whose directories are removed, and the table is loaded with them'
blob_before_mutation=$(blob_of_key_column)
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected UPDATE extra = extra + 1 WHERE 1 SETTINGS mutations_sync = 1"
wait_for_removal_of_old_parts
[[ -n "$blob_before_mutation" && $(blob_of_key_column) == "$blob_before_mutation" ]] && echo 'the file of a column that the mutation did not change is a hard link'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected;
ATTACH TABLE elected;
CHECK TABLE elected SETTINGS check_query_single_value_result = 1;
SELECT count(), sum(key), countIf(endsWith(value, '!')), sum(extra) FROM elected;
"

# The objects of the lease are not files of the disk, and they are in the directory of the table.
echo '-- the blobs are removed with their last links: every blob on the disk belongs to a file'
$CLICKHOUSE_CLIENT -q "
    SELECT
        (SELECT count() FROM s3('http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/**', 'clickhouse', 'clickhouse', 'One')
            WHERE position(_path, '/__meta/') = 0 AND position(_path, '/store/') = 0)
        - (SELECT uniqExact(remote_path) FROM system.remote_data_paths WHERE disk_name = '${disk_name}')"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE elected;
DROP TABLE plain SYNC;
"
