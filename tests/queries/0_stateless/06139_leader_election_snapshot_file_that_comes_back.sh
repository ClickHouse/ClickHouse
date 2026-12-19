#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3, and a test that arms a fail point must not run in the fast test
# Tag no-parallel: the fail point is global, it would pause the first write of the snapshot of a disk of another test
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# The servers that write to the object storage of a `leader_election` table replace the snapshot of the metadata on
# the condition that the file is still the one that their state is known to include. The condition names the ETag of
# the file, and the ETag is a function of the content, so the condition is of use only if the file that it names
# cannot come back after it is replaced. A file of a server that has not learned yet that the storage is shared can:
# such a server writes the same bytes for the same state, and without a condition.
#
# Here a server finds the file of such a server and lists the object storage. Then the leader writes a part and
# publishes the snapshot with it, the server that did not know writes its file once more, and the first server writes
# what it has listed. Its condition must not be satisfied by the file that came back: what it has listed lacks
# the part, and its file has the token of a writer, so a read-only disk would use it and miss the part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
saved_snapshot="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_saved/snapshot.bin"
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse"
fail_point='plain_object_storage_pause_before_first_conditional_snapshot_write'

# The disk of another server on the same object storage. A server does not let two of its writable disks store data
# in the same place, and this disk stands for a disk of another server, so it names the object storage by its address.
other_server_disk_args="type = s3_plain_rewritable, endpoint = 'http://127.0.0.1:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse"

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

saved_hash=0
function snapshot_is_the_saved_one()
{
    read_snapshot "cityHash64(data) = ${saved_hash}"
}

# Writes the saved file as the snapshot, as a server that does not know that the storage is shared does: without
# a condition and without the token.
function write_saved_snapshot()
{
    while clickhouse_test_time_left; do
        $CLICKHOUSE_CLIENT -m -q "
            INSERT INTO FUNCTION s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')
            SETTINGS s3_truncate_on_insert = 1
            SELECT data FROM s3('${saved_snapshot}', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String');
        " 2>/dev/null && break
        sleep 0.5
    done
}

# A read-only disk keeps the state it loaded, so a read of the current state is done with a new disk, whose number is
# the argument.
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
DROP TABLE IF EXISTS other_server SYNC;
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

# The snapshot is written in the background after a change. Keep the one with the first insert: a read-only disk
# that uses a snapshot from before the insert has no rows, so the attempt counts only if the disk has the rows, and
# the snapshot is the saved one after the disk has loaded it.
expected=$($CLICKHOUSE_CLIENT -q "SELECT count(), sum(key) FROM writer")
while clickhouse_test_time_left; do
    sleep 0.5
    $CLICKHOUSE_CLIENT -m -q "
        INSERT INTO FUNCTION s3('${saved_snapshot}', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')
        SETTINGS s3_truncate_on_insert = 1
        SELECT data FROM s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String');
    " 2>/dev/null || continue
    saved_hash=$($CLICKHOUSE_CLIENT -q "SELECT cityHash64(data) FROM s3('${saved_snapshot}', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')")
    readers=$((readers + 1))
    actual=$(read_with_new_disk "${readers}")
    [[ "${actual}" == "${expected}" && "$(snapshot_is_the_saved_one)" == 1 ]] && break
done
echo "reader after the first insert: ${actual}"

# A server that does not know that the storage is shared writes the snapshot with this state.
write_saved_snapshot

# The fail point pauses one write, but disarm it on every exit path in case nothing has reached it.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${fail_point}" ||:' EXIT
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${fail_point}"

# Another server starts: a disk on the same object storage, with a table of its own. It finds out that the storage is
# shared, lists it, and writes what it has listed. This write, the first of the disk, is paused right before the request.
# It is done in the background, and the query is too: the test goes on whether or not the query waits for the write.
#
# The table is in a directory of its own, and it is a `leader_election` table as well: a server removes the directory of
# a table that is dropped from every disk that has it, and here two disks of one server have it, while the data of
# a `leader_election` table is not removed when the table is dropped.
$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_any_query = 0;
CREATE TABLE other_server (key Int32) ENGINE = MergeTree ORDER BY key
SETTINGS disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_other_server', ${other_server_disk_args}), leader_election = 1;
" &
timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${fail_point} PAUSE" || echo 'the write of the snapshot of the other server did not start'

# The leader writes a part and publishes the snapshot with it. The saved file is replaced by then.
$CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(100, 100)"
while clickhouse_test_time_left; do
    [[ "$(snapshot_is_the_saved_one)" == 0 ]] && break
    sleep 0.5
done
wait_for_reader
echo "reader after the second insert: ${actual}"

# The server that does not know writes its file once more, and the other server continues: it writes what it has listed.
write_saved_snapshot
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${fail_point}"
wait

# What the other server does replaces the saved file. Whatever is there after that, a read-only disk has the part.
while clickhouse_test_time_left; do
    [[ "$(snapshot_is_the_saved_one)" == 0 ]] && break
    sleep 0.5
done
readers=$((readers + 1))
echo "reader after the write of the server that listed the storage before the second insert: $(read_with_new_disk "${readers}")"

$CLICKHOUSE_CLIENT -q "INSERT INTO writer SELECT number, toString(number) FROM numbers(200, 100)"
wait_for_reader
echo "reader after the third insert: ${actual}"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE other_server SYNC;
DROP TABLE writer;
"
