#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# With `non_replicated_deduplication_window`, the deduplication log of a `leader_election` table is on the shared
# storage, and a node loads it when it takes the lease. A retry of an insert is deduplicated also after a takeover,
# and after the partition with its rows is dropped, the same block is accepted again, also after a takeover.
# The table is loaded again to make a takeover: its node takes the lease that it has left after the session timeout.
# The window is wider than the number of inserts, so only the drop of the partition removes the block from it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 3, leader_election_session_timeout = 10,
    non_replicated_deduplication_window = 100;
"

# Waits until the only node of the table is the leader. The probe block differs every time, so it is not
# deduplicated, and its rows are not counted below.
probe=1000
function wait_for_leader()
{
    while clickhouse_test_time_left; do
        probe=$((probe + 1))
        $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (${probe})" 2>/dev/null && break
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

echo '-- an insert and its retry'
insert_block
insert_block

echo '-- a retry after a takeover'
takeover
insert_block

echo '-- the same block after its partition was dropped and after a takeover'
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DROP PARTITION ID 'all'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM elected"
takeover
insert_block

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
