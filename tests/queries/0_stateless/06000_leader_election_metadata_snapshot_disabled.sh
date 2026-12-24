#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# Several servers write to the object storage of a `leader_election` table, and `metadata_snapshot_enabled` may differ
# between them. A server with the snapshots disabled does not write the state to the snapshot file, but it must not
# leave there the state of another server that lacks its changes: it replaces the file with a file without the state
# (the format version 0), and the server with the snapshots enabled writes the state again with its next change
# (the format version 2: the state with an identifier of the publication, as on every storage that several servers
# write to).
#
# The other server is `clickhouse-local` here, with a disk on the same endpoint and a table of its own. It finds out
# that the storage is written by several servers from the snapshot file itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse"

# The first byte of the snapshot file. A read fails when the file is replaced meanwhile
# (`S3_OBJECT_CHANGED_DURING_READ`), and a server replaces the file after every change: the read is repeated then.
function snapshot_format_version()
{
    local version=''
    while clickhouse_test_time_left; do
        version=$($CLICKHOUSE_CLIENT -q "
            SELECT reinterpretAsUInt8(substring(data, 1, 1))
            FROM s3('${endpoint}__meta/snapshot.bin', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')" 2>/dev/null) && break
        sleep 0.5
    done
    echo "${version}"
}

function wait_for_snapshot_format_version()
{
    local version=''
    while clickhouse_test_time_left; do
        version=$(snapshot_format_version)
        [[ "${version}" == "$1" ]] && break
        sleep 0.5
    done
    echo "snapshot format version $2: ${version}"
}

# The server-side AST fuzzer clones a CREATE TABLE as `<name>__fuzz_N`: such a table would write to the same disk.
$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_any_query = 0;
DROP TABLE IF EXISTS with_election SYNC;

CREATE TABLE with_election (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', ${disk_args}), leader_election = 1;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO with_election SELECT number, toString(number) FROM numbers(100)" 2>/dev/null && break
    sleep 1
done
wait_for_snapshot_format_version 2 "after an insert into the table with leader election"

# The other server has the snapshots disabled. It does not remove the snapshot file of a storage that several servers
# write to, as it would do with a file of a storage of its own: it replaces the file, not later than when it stops.
function other_server()
{
    $CLICKHOUSE_LOCAL -m -q "
        CREATE TABLE without_snapshot (key Int32, value String) ENGINE = MergeTree ORDER BY key
        SETTINGS disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_other', metadata_snapshot_enabled = 0, ${disk_args});
        $1
    "
}

other_server "
    INSERT INTO without_snapshot SELECT number, toString(number) FROM numbers(100);
    SELECT 'other server', count(), sum(key) FROM without_snapshot;
    DROP TABLE without_snapshot SYNC;
"
wait_for_snapshot_format_version 0 "after the changes of a server with the snapshots disabled"

# The write of the next state is conditional on the previous file, so the server with the snapshots enabled finds out
# that the file was replaced, lists the object storage and writes the state.
$CLICKHOUSE_CLIENT -q "INSERT INTO with_election SELECT number, toString(number) FROM numbers(100, 100)"
wait_for_snapshot_format_version 2 "after an insert into the table with leader election"

# That state does not have the next changes of the other server.
other_server "
    INSERT INTO without_snapshot SELECT number, toString(number) FROM numbers(50);
    SELECT 'other server', count(), sum(key) FROM without_snapshot;
    DROP TABLE without_snapshot SYNC;
"
wait_for_snapshot_format_version 0 "after the changes of a server with the snapshots disabled"

$CLICKHOUSE_CLIENT -q "INSERT INTO with_election SELECT number, toString(number) FROM numbers(200, 100)"
wait_for_snapshot_format_version 2 "after an insert into the table with leader election"

$CLICKHOUSE_CLIENT -q "SELECT 'with_election', count(), sum(key) FROM with_election"

$CLICKHOUSE_CLIENT -q "DROP TABLE with_election SYNC"
