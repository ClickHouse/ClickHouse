#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# A mutation that deletes all the rows of a part leaves an empty part with `remove_empty_parts = 0`. Unlike the empty
# part that covers a dropped partition, it does not remove the block of the insert from the deduplication window,
# as in an ordinary `MergeTree`: a retry of the insert is deduplicated also after a takeover, which reconciles the
# deduplication log with the parts. After the partition is dropped, the same block is accepted again.
# The table is loaded again to make a takeover: its node takes the lease that it has left after the session timeout.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

# The probes of `wait_for_leader` are in another partition, and nothing is merged except by `OPTIMIZE`, so the part
# of the block is changed only by the mutation in the first cases, and by the merge and the mutation in the last one.
# The outdated parts are kept: the last case needs them at the takeover.
function create_table()
{
    local engine="${1:-MergeTree}"
    local columns="${2:-x UInt64}"
    $CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS elected;

    CREATE TABLE elected (${columns}) ENGINE = ${engine} ORDER BY x PARTITION BY x >= 1000
    SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 3, leader_election_session_timeout = 10,
        non_replicated_deduplication_window = 100, remove_empty_parts = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
        old_parts_lifetime = 3600;
    "
}
create_table

probe=1000
function wait_for_leader()
{
    while clickhouse_test_time_left; do
        probe=$((probe + 1))
        $CLICKHOUSE_CLIENT -q "INSERT INTO elected (x) VALUES (${probe})" 2>/dev/null && break
        sleep 1
    done
}

function insert_block()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (1), (2), (3)"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM elected WHERE x < 1000"
}

function takeover()
{
    $CLICKHOUSE_CLIENT -m -q "
    DETACH TABLE elected;
    ATTACH TABLE elected;
    "
    wait_for_leader
}

wait_for_leader

echo '-- an insert, the deletion of all its rows, a retry'
insert_block
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DELETE WHERE x < 1000 SETTINGS mutations_sync = 1"
insert_block
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active AND partition = '0' AND rows = 0"

echo '-- a retry after a takeover'
takeover
insert_block

echo '-- the same block after its partition was dropped and after a takeover'
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DROP PARTITION 0"
takeover
insert_block

echo '-- two inserts merged before the deletion of all their rows, retries, a takeover, retries'
function insert_two_blocks()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (10)"
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (20)"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM elected WHERE x >= 10 AND x < 1000"
}
insert_two_blocks
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected PARTITION 0 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active AND partition = '0' AND rows > 0"
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DELETE WHERE x < 1000 SETTINGS mutations_sync = 1"
insert_two_blocks
takeover
insert_two_blocks

# A merge of the single empty part has the shape of the empty part that covers a dropped part: the same block range
# and mutation version, the level above by one, and the merged part is kept as outdated. It is not a drop, though.
echo '-- an insert, the deletion of all its rows, a merge of the empty part, a retry, a takeover, a retry'
create_table
wait_for_leader
insert_block
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DELETE WHERE x < 1000 SETTINGS mutations_sync = 1"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected PARTITION 0 FINAL SETTINGS optimize_skip_merged_partitions = 0"
$CLICKHOUSE_CLIENT -q "SELECT active, level, rows FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND partition = '0' ORDER BY active, level, rows"
insert_block
takeover
insert_block

# A merge of several parts can remove all their rows without a mutation: the rows of a `SummingMergeTree` with the
# sums of zero. The empty part is not a drop either.
echo '-- two inserts cancelled by a SummingMergeTree merge, a retry, a takeover, a retry'
create_table SummingMergeTree "x UInt64, v Int64"
wait_for_leader
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (1, 1)"
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (1, -1)"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected PARTITION 0 FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active AND partition = '0' AND rows = 0"
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (1, 1)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(v) FROM elected WHERE x < 1000"
takeover
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (1, 1)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(v) FROM elected WHERE x < 1000"

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
