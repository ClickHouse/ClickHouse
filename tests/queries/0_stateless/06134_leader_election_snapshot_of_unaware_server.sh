#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# Several servers write to the object storage of a `leader_election` table, and each of them replaces the snapshot of
# the metadata only with a state that is known to be not older: the write is conditional, and the file has the token
# of its writer. A server that has not learned yet that the storage is shared (it has started when nothing told that,
# and its table has not declared the directory yet) writes the snapshot as the only writer of a storage does: without
# the condition and without the token, so its older state may replace a newer snapshot.
#
# The storage has a marker for that, `__meta/multiple_writers`. While the marker is there, a read-only disk
# does not use a snapshot without the token: it lists the object storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
saved_snapshot="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_saved/snapshot.bin"
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse"

# The result of a query that reads the snapshot file as one string, `data`. A read fails while there is no file, and
# also when the file is replaced meanwhile (`S3_OBJECT_CHANGED_DURING_READ`), so it is repeated until it succeeds.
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

# A read-only disk keeps the state it loaded, so every read is done with a new disk, whose number is the argument.
readers=0
function read_with_new_disk()
{
    $CLICKHOUSE_CLIENT -m -q "
        SET ast_fuzzer_any_query = 0;
        CREATE TABLE reader (key Int32, value String) ENGINE = MergeTree ORDER BY key
        SETTINGS table_disk = 1, disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_reader_$1', ${disk_args});
        SELECT count(), sum(key) FROM reader;
        DROP TABLE reader SYNC;
    " 2>&1
}

# Reads with new disks until the result is the one of the table, and leaves it in `actual`. It must not be called in
# a subshell: the number of the disks is counted here.
actual=''
function wait_for_reader()
{
    local expected
    expected=$($CLICKHOUSE_CLIENT -q "SELECT count(), sum(key) FROM writer")
    while clickhouse_test_time_left; do
        readers=$((readers + 1))
        actual=$(read_with_new_disk "${readers}")
        [[ "${actual}" == "${expected}" ]] && break
        sleep 0.5
    done
}

# The server-side AST fuzzer clones a CREATE TABLE as `<name>__fuzz_N`, and such a table would share the root of the disk.
# No merges: then the table changes the storage, and so writes the snapshot, only with its inserts.
$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_any_query = 0;
DROP TABLE IF EXISTS writer;
DROP TABLE IF EXISTS reader SYNC;

CREATE TABLE writer (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS table_disk = 1, disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_writer', ${disk_args}),
         leader_election = 1, min_bytes_for_wide_part = 0, old_parts_lifetime = 600;

SYSTEM STOP MERGES writer;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

echo "marker exists: $($CLICKHOUSE_CLIENT -q "
    SELECT count() FROM s3('${endpoint}__meta/multiple_writers', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')")"

# The snapshot is written in the background after a change. Keep the one with the first insert: it is what a server
# that has listed the storage at this moment would publish.
wait_for_reader
echo "reader after the first insert: ${actual}"
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -m -q "
        INSERT INTO FUNCTION s3('${saved_snapshot}', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')
        SETTINGS s3_truncate_on_insert = 1
        SELECT data FROM s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String');
    " 2>/dev/null && break
    sleep 0.5
done
saved_hash=$($CLICKHOUSE_CLIENT -q "SELECT cityHash64(data) FROM s3('${saved_snapshot}', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')")

$CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(100, 100)"
wait_for_reader
echo "reader after the second insert: ${actual}"

# A server with the older state replaces the snapshot without the condition and without the token. Do the same by
# hand: the file is a valid snapshot that lacks the second insert, and a file written this way has no token.
# A read-only disk does not use it: it lists the object storage.
#
# The table does not write the snapshot before its next insert. Still, the read counts only if the snapshot was
# the older one before the read-only disk was created and after it was dropped.
function snapshot_is_the_older_one()
{
    read_snapshot "cityHash64(data) = ${saved_hash}"
}

actual=''
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -m -q "
        INSERT INTO FUNCTION s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')
        SETTINGS s3_truncate_on_insert = 1
        SELECT data FROM s3('${saved_snapshot}', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String');
    "
    [[ "$(snapshot_is_the_older_one)" == 1 ]] || continue
    readers=$((readers + 1))
    actual=$(read_with_new_disk "${readers}")
    [[ "$(snapshot_is_the_older_one)" == 1 ]] && break
done
echo "reader with the older snapshot without the token: ${actual}"

# The table finds out that the snapshot is not the one it wrote when it writes the next one, lists the object storage
# and writes the snapshot.
$CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(200, 100)"
wait_for_reader
echo "reader after the third insert: ${actual}"

$CLICKHOUSE_CLIENT -q "DROP TABLE writer"
