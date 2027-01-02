#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-parallel: uses failpoints
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# A part with a projection is two directories, and every directory of a `plain_rewritable` disk has its own metadata
# object, so the rename that publishes the part is two requests. Under `leader_election` a rename of a directory is not
# taken back once the request for the directory itself is sent, so it must not stop in the middle:
# - The directory of the projection gets its new path first, and that is taken back if the rename stops there.
# - The request for the directory of the part is the last one, and if it fails, the rename is finished.
# Either way the part is not left half-renamed on the shared storage, and its node stays the leader.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

stop_before_the_last_request="plain_object_storage_write_fail_on_shared_directory_move_after_first"
lose_the_answer_to_the_last_request="plain_object_storage_fail_after_shared_directory_rename"

function cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
        SYSTEM DISABLE FAILPOINT ${stop_before_the_last_request};
        SYSTEM DISABLE FAILPOINT ${lose_the_answer_to_the_last_request};"
}
trap cleanup EXIT

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, enable_hard_links = 0, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (key Int32, value UInt64, PROJECTION by_value (SELECT value, count() GROUP BY value))
ENGINE = MergeTree ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1;

SYSTEM STOP MERGES elected;
"

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number % 10 FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

# How many directories of the table on the shared storage are named as a part, and how many directories of
# projections are inside them.
function part_directories()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT uniqExactIf(directory, NOT endsWith(directory, '.proj')), uniqExactIf(directory, endsWith(directory, '.proj'))
        FROM
        (
            SELECT extract(local_path, '/(all_[0-9_]+(/[a-z_]+[.]proj)?)/[^/]+\$') AS directory
            FROM system.remote_data_paths
            WHERE disk_name = '${disk_name}'
        )
        WHERE directory != ''"
}

# What the table has: rows, projections of active parts and the broken ones among them, detached parts.
function table_state()
{
    $CLICKHOUSE_CLIENT -m -q "
        SELECT count() FROM elected;
        SELECT count(), countIf(is_broken) FROM system.projection_parts WHERE database = currentDatabase() AND table = 'elected' AND active;
        SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'elected';"
}

echo '-- the part of the first insert'
part_directories

echo '-- the rename of the next part stops after the directory of its projection has got its new path'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${stop_before_the_last_request}"
$CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number % 10 FROM numbers(100, 100)" 2>&1 | grep -o -m 1 -F 'FAULT_INJECTED'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${stop_before_the_last_request}"

echo '-- nothing of that part is under its final name'
part_directories

echo '-- the node is still the leader: the next insert is accepted at once'
$CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, number % 10 FROM numbers(200, 100)"
part_directories
table_state

echo '-- the answer to the request that renames the directory of the part is lost: the rename is finished'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${lose_the_answer_to_the_last_request}"
# The query succeeds, and the server logs the request that has failed as an error. The client does not ask for the
# logs of this query, so that the message is not in its output if the part is written in the thread of the query.
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "INSERT INTO elected SELECT number, number % 10 FROM numbers(300, 100)"
# The failpoint fires once, and it is disabled after that: so it has fired.
$CLICKHOUSE_CLIENT -q "SELECT enabled FROM system.fail_points WHERE name = '${lose_the_answer_to_the_last_request}'"
part_directories
table_state

echo '-- and the table has the same after it is loaded again'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected;
ATTACH TABLE elected;
"
table_state

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
