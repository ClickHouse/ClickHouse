#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`
# Tag no-parallel: the failpoint rejects the commits of all the `leader_election` tables of the server

# A mutation deletes all the rows of a part, and its commit is rejected after the empty result was published on the
# shared storage. The empty result is what removes the rows of the source part, so it is not renamed back to a
# temporary directory: it stays published, the node gives up its leadership epoch, and the takeover that follows loads
# it from the storage. The source part is kept (`old_parts_lifetime`), so if the empty result were lost, the source part
# would become active again on the next load of the table, and the deleted rows would come back.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
failpoint="merge_tree_leader_election_stale_lease_before_commit"

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"' EXIT

# The parts are not merged in the background (the limit on the size of a merge is one byte).
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 1, leader_election_session_timeout = 4,
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1, old_parts_lifetime = 3600;
"

# How many times a node of this server became the leader of a table (no other test runs at the same time).
function acquisitions()
{
    $CLICKHOUSE_CLIENT -q "SELECT value FROM system.events WHERE event = 'MergeTreeLeaderElectionAcquired'"
}

function wait_for()
{
    while clickhouse_test_time_left; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" = 1 ] && return
        sleep 0.5
    done
    echo "Timed out waiting for: $1"
}

function show_table()
{
    $CLICKHOUSE_CLIENT -m -q "
        SELECT count() FROM elected;
        SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active AND rows > 0;"
}

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (1), (2), (3)" 2>/dev/null && break
    sleep 1
done
acquisitions_before=$(acquisitions)

echo '-- the commit of the mutation that deletes all the rows is rejected after its empty result was published'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DELETE WHERE 1 SETTINGS mutations_sync = 0"

echo '-- the node gives up its leadership epoch and becomes the leader again'
wait_for "SELECT value > ${acquisitions_before} FROM system.events WHERE event = 'MergeTreeLeaderElectionAcquired'"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
wait_for "SELECT count() = 1 AND min(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'elected'"
echo 1

echo '-- the deleted rows do not come back'
show_table

# The source part is not looked for in `system.parts` before the reload: while the node was a follower, it has let
# the leader remove the outdated part (`released_to_leader_cleanup`), and `system.parts` skips such a part. It is
# still on the storage (`old_parts_lifetime`), and the reload loads it as outdated.
echo '-- the same after the table is loaded from the storage again, and the source part is still there'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected;
ATTACH TABLE elected;
"
show_table
# The outdated source part is loaded asynchronously after `ATTACH`, and `system.parts` does not show it until then.
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT LOADING PARTS elected"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND NOT active AND rows = 3"

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
