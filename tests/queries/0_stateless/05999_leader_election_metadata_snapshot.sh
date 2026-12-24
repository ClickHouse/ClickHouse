#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# The disk of a `leader_election` table publishes the snapshot of its metadata for the read-only disks
# (`metadata_snapshot_enabled`, the default). Several servers write to such a disk, so a snapshot is replaced only by
# a state that is known to be not older, with a conditional write. A read-only disk on the same endpoint loads the
# snapshot and sees what the leader has written, including the result of a mutation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse"

# The server-side AST fuzzer clones a CREATE TABLE as `<name>__fuzz_N`, and such a table would share the root of the disk.
$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_any_query = 0;
DROP TABLE IF EXISTS writer;
DROP TABLE IF EXISTS reader SYNC;

CREATE TABLE writer (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = 1, disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_writer', ${disk_args}),
         leader_election = 1, min_bytes_for_wide_part = 0, old_parts_lifetime = 600;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

# The result of a query that reads the snapshot file as one string, `data`. A read fails while there is no file, and
# also when the file is replaced meanwhile (`S3_OBJECT_CHANGED_DURING_READ`): the table replaces the file after every
# change. So the read is repeated until it succeeds.
function read_snapshot()
{
    local result=''
    while clickhouse_test_time_left; do
        result=$($CLICKHOUSE_CLIENT -q "
            SELECT $1 FROM s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')" 2>/dev/null) && break
        sleep 0.5
    done
    echo "${result}"
}

function snapshot_exists()
{
    read_snapshot "count()"
}

# The snapshot is written in the background after a change.
echo "snapshot exists: $(snapshot_exists)"

# No merges after the mutation: then the table changes the storage, and so writes the snapshot, only with its inserts.
$CLICKHOUSE_CLIENT -m -q "
INSERT INTO writer SELECT number, toString(number) FROM numbers(100, 100);
ALTER TABLE writer UPDATE value = concat(value, '!') WHERE key % 2 = 0 SETTINGS mutations_sync = 1;
SYSTEM STOP MERGES writer;
"
expected=$($CLICKHOUSE_CLIENT -q "SELECT count(), sum(key), countIf(endsWith(value, '!')) FROM writer")
echo "writer: ${expected}"

# A read-only disk keeps the state it loaded, so every read is done with a new disk, whose number is the argument.
readers=0
function read_with_new_disk()
{
    $CLICKHOUSE_CLIENT -m -q "
        SET ast_fuzzer_any_query = 0;
        CREATE TABLE reader (key Int32, value String) ENGINE = MergeTree ORDER BY key
        SETTINGS table_disk = 1, disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_reader_$1', ${disk_args});
        SELECT count(), sum(key), countIf(endsWith(value, '!')) FROM reader;
        DROP TABLE reader SYNC;
    " 2>&1
}

# The snapshot is written after a delay, so try until it has the result of the mutation.
actual=''
while clickhouse_test_time_left; do
    readers=$((readers + 1))
    actual=$(read_with_new_disk "${readers}")
    [[ "${actual}" == "${expected}" ]] && break
    sleep 0.5
done
echo "reader: ${actual}"
echo "snapshot exists: $(snapshot_exists)"

# The first byte of the snapshot file.
function snapshot_format_version()
{
    read_snapshot "reinterpretAsUInt8(substring(data, 1, 1))"
}

# Another server that could not write its changes to the snapshot replaces it with a file without the state: the format
# version 0 and a random string. Do the same by hand. A read-only disk lists the object storage then, as if there were
# no snapshot. The table does not write the snapshot before its next insert.
$CLICKHOUSE_CLIENT -m -q "
INSERT INTO FUNCTION s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')
SETTINGS s3_truncate_on_insert = 1
SELECT concat('\0', randomPrintableASCII(32));
"
echo "snapshot format version: $(snapshot_format_version)"
readers=$((readers + 1))
echo "reader without the state in the snapshot: $(read_with_new_disk "${readers}")"

# The table finds out that the snapshot is not the one it wrote when it writes the next one: the write is conditional.
# Then it lists the object storage and writes the snapshot. The snapshot of a storage that several servers write to has
# the format version 2: it has an identifier of its publication in it.
$CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(200, 100)"
expected=$($CLICKHOUSE_CLIENT -q "SELECT count(), sum(key), countIf(endsWith(value, '!')) FROM writer")

version=''
while clickhouse_test_time_left; do
    version=$(snapshot_format_version)
    [[ "${version}" == 2 ]] && break
    sleep 0.5
done
echo "snapshot format version: ${version}"

actual=''
while clickhouse_test_time_left; do
    readers=$((readers + 1))
    actual=$(read_with_new_disk "${readers}")
    [[ "${actual}" == "${expected}" ]] && break
    sleep 0.5
done
echo "reader: ${actual}"

$CLICKHOUSE_CLIENT -q "DROP TABLE writer"
