#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`
# Tag no-parallel: the failpoints act on all the `leader_election` tables of the server

# A merge has checked its leadership epoch and holds the publication lock, but has not renamed its part yet. Meanwhile
# the same table instance gives up its leadership (another merge leaves its published part in place) and takes the lease
# again. The takeover waits for the rename of the paused merge, so the listing of the takeover sees its part; the commit
# of the paused merge is then rejected, and its part stays published. No row is lost or duplicated, the parts do not
# intersect, and later merges work.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, enable_hard_links = 0, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
pause_failpoint="merge_tree_leader_election_pause_after_publication_epoch_check"
reject_failpoint="merge_tree_leader_election_stale_lease_before_commit"

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${reject_failpoint}"; $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${pause_failpoint}"' EXIT

# The parts are not merged in the background (the limit on the size of a merge is one byte), only by `OPTIMIZE`.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (x UInt64) ENGINE = MergeTree PARTITION BY x % 2 ORDER BY x
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 1, leader_election_session_timeout = 4,
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1;
"

# Inserts when the only node of the table is the leader.
function insert_when_writable()
{
    while clickhouse_test_time_left; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES $1" 2>/dev/null && break
        sleep 0.5
    done
}

# How many times a node of this server became the leader of a table (no other test runs at the same time).
function acquisitions()
{
    $CLICKHOUSE_CLIENT -q "SELECT value FROM system.events WHERE event = 'MergeTreeLeaderElectionAcquired'"
}

# The names of the parts are not shown: every acquisition of the lease continues the block numbers above
# the reservation of the previous lease, which depends on how many times that lease was renewed.
function show_table()
{
    $CLICKHOUSE_CLIENT -m -q "
        SELECT count(), sum(x) FROM elected;
        SELECT partition, level, rows FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active
        ORDER BY partition, min_block_number;"
}

insert_when_writable "(0), (1), (2), (3)"
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (4), (5), (6), (7)"

echo '-- the merge of the partition 0 pauses after the check of its epoch, before the publishing rename'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${pause_failpoint}"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected PARTITION 0 FINAL" > "${CLICKHOUSE_TMP}/paused_merge.log" 2>&1 &
paused_merge_pid=$!
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${pause_failpoint} PAUSE"
acquisitions_before=$(acquisitions)

echo '-- the commit of the merge of the partition 1 is rejected after its part was published: the node gives up its leadership'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${reject_failpoint}"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected PARTITION 1 FINAL" 2>&1 | grep -o -m 1 'Simulated leadership loss between the publishing renames and the commit'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${reject_failpoint}"

echo '-- the same instance takes the lease again, and its takeover waits for the paused merge'
while clickhouse_test_time_left && (( $(acquisitions) <= acquisitions_before )); do
    sleep 0.1
done
echo $(( $(acquisitions) > acquisitions_before ))
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (100)" 2>&1 | grep -o -m 1 'TABLE_IS_READ_ONLY'

echo '-- the paused merge publishes its part, and its commit is rejected: it was admitted in the earlier epoch'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${pause_failpoint}"
wait "${paused_merge_pid}"
grep -c -m 1 'Exception' "${CLICKHOUSE_TMP}/paused_merge.log"

echo '-- the takeover has loaded both merged parts from the storage: no row is lost or duplicated'
insert_when_writable "(8)"
show_table

echo '-- later merges work'
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected FINAL"
show_table

echo '-- the same after the table is loaded from the storage again'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected;
ATTACH TABLE elected;
"
insert_when_writable "(9)"
show_table

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
