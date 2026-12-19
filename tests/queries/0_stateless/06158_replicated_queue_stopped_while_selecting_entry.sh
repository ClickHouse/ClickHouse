#!/usr/bin/env bash
# Tags: replica, zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest, no-simple-replicated-merge-tree
# no-replicated-database: creates two explicit replicas (r1, r2) sharing one ZooKeeper path
# no-parallel, no-fasttest: the test uses a fail point
# no-simple-replicated-merge-tree: the test is about the replication queue of `ReplicatedMergeTree`, which `SimpleReplicatedMergeTree` does not have.

# `SYSTEM STOP REPLICATION QUEUES` used to let one more entry of the queue be executed after the query had returned:
# the background task checked that the queue was not stopped, then requested the committing blocks from Keeper,
# and only after that it selected an entry, without looking at the state of the queue again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PAUSE=replicated_queue_pause_before_selecting_entry

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE" 2>/dev/null
}
trap cleanup EXIT

# The fail point pauses every background task that is about to select an entry, so no entry is selected while it is enabled,
# whichever task reaches it first. The entry of r2 appears after the fail point was enabled.
# The fetches of r2 are stopped: if r2 selects the entry, the entry is postponed, and the queue remembers that.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE r1 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06158/t', 'r1') ORDER BY k;
    CREATE TABLE r2 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06158/t', 'r2') ORDER BY k;
    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM STOP FETCHES r2;
    SYSTEM ENABLE FAILPOINT $PAUSE;
    INSERT INTO r1 VALUES (1);
"

# The new entry wakes up the background task of r2: it has checked that the queue is not stopped,
# and it is paused before selecting the entry. The queue is stopped at this moment.
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r2 PULL;
    SYSTEM WAIT FAILPOINT $PAUSE PAUSE;
    SYSTEM STOP REPLICATION QUEUES r2;
    SYSTEM DISABLE FAILPOINT $PAUSE;
"

# The entry is in the queue, and nothing has looked at it.
$CLICKHOUSE_CLIENT -q "
    SELECT 'entries', count(), 'postponed', sum(num_postponed), 'tries', sum(num_tries)
    FROM system.replication_queue WHERE database = currentDatabase() AND table = 'r2';
"

$CLICKHOUSE_CLIENT -q "
    SYSTEM START FETCHES r2;
    SYSTEM START REPLICATION QUEUES r2;
    SYSTEM START REPLICATION QUEUES r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows', count() FROM r2;
    DROP TABLE r1, r2;
"
