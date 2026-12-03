#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# Mutations of a `leader_election` table on a disk with hard links (`enable_hard_links`, the default).
# The number of links to a blob is known only to the server that made the links, so in the directory of such a table
# a hard link is made as a copy: no blob of the table is shared between two files, while a table without
# `leader_election` on the same disk still shares them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

# The old parts are kept, so that the files of a mutated part and of its source exist at the same time.
# The parts are wide and are not packed into one file, so that a mutation links the files that it does not change.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;
DROP TABLE IF EXISTS plain;

CREATE TABLE elected (key Int32, value String, extra UInt64) ENGINE = MergeTree ORDER BY key PARTITION BY key % 2
SETTINGS disk = ${disk}, leader_election = 1, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, old_parts_lifetime = 600;

CREATE TABLE plain (key Int32, value String, extra UInt64) ENGINE = MergeTree ORDER BY key PARTITION BY key % 2
SETTINGS disk = ${disk}, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, old_parts_lifetime = 600;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, toString(number), number FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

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

echo '-- update, delete and lightweight delete on the leader'
$CLICKHOUSE_CLIENT -m -q "
INSERT INTO plain SELECT number, toString(number), number FROM numbers(100, 100);

ALTER TABLE elected UPDATE value = concat(value, '!') WHERE key % 3 = 0 SETTINGS mutations_sync = 1;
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

echo '-- no blob of the table is linked twice, unlike the blobs of a table without leader_election'
$CLICKHOUSE_CLIENT -q "ALTER TABLE plain UPDATE extra = extra + 1 WHERE 1 SETTINGS mutations_sync = 1"
shared_blobs elected
[[ $(shared_blobs plain) -gt 0 ]] && echo 'plain shares blobs'

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE elected;
DROP TABLE plain SYNC;
"
