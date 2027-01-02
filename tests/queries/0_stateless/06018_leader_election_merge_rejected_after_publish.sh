#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`
# Tag no-parallel: the failpoint rejects the commits of all the `leader_election` tables of the server

# The commit of a merge is rejected after the merged part was published on the shared storage. The merged part holds
# the rows of its source parts, so it is not renamed back to a temporary directory: it stays published, the node gives
# up its leadership epoch, and the takeover that follows loads the part from the storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
disk="disk(name = '${disk_name}', type = s3_plain_rewritable, enable_hard_links = 0, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
failpoint="merge_tree_leader_election_stale_lease_before_commit"

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"' EXIT

# The parts are not merged in the background (the limit on the size of a merge is one byte), only by `OPTIMIZE`.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;

CREATE TABLE elected (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 1, leader_election_session_timeout = 4,
    max_bytes_to_merge_at_min_space_in_pool = 1, max_bytes_to_merge_at_max_space_in_pool = 1;
"

# Inserts when the only node of the table is the leader.
function insert_when_writable()
{
    while clickhouse_test_time_left; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES $1" 2>/dev/null && break
        sleep 1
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
        SELECT level, rows FROM system.parts WHERE database = currentDatabase() AND table = 'elected' AND active ORDER BY min_block_number;"
}

insert_when_writable "(1), (2), (3)"
$CLICKHOUSE_CLIENT -q "INSERT INTO elected VALUES (4), (5), (6)"
acquisitions_before=$(acquisitions)

echo '-- the commit of the merge is rejected after the merged part was published'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE elected FINAL" 2>&1 | grep -o -m 1 'Simulated leadership loss between the publishing renames and the commit'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"

echo '-- the node gives up its leadership epoch and becomes the leader again'
insert_when_writable "(7)"
echo $(( $(acquisitions) > acquisitions_before ))

echo '-- the merged part is loaded from the storage: no row is lost or duplicated'
show_table

echo '-- the same after the table is loaded from the storage again'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected;
ATTACH TABLE elected;
"
insert_when_writable "(8)"
show_table

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
