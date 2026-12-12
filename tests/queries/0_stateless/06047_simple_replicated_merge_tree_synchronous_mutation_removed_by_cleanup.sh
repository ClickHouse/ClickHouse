#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the mutation is executed on one replica.
# no-parallel, no-fasttest: the test enables fail points.

# The query that creates a mutation loses the connection with Keeper and takes long to find out that its transaction was committed.
# In the meantime the mutation is loaded by the replica, it is done, and it is removed from Keeper as a finished one.
# The query must not take it for a mutation that was killed right after it was created.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CONNECTION_LOSS=simple_replicated_merge_tree_connection_loss_after_commit
PAUSE=simple_replicated_merge_tree_pause_before_checking_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $CONNECTION_LOSS; SYSTEM DISABLE FAILPOINT $PAUSE"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;

    -- The finished mutations are not kept, and the cleanup runs every second.
    CREATE TABLE t (key UInt64, value UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key
        SETTINGS finished_mutations_to_keep = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;
    INSERT INTO t VALUES (1, 1);

    SYSTEM ENABLE FAILPOINT $CONNECTION_LOSS;
    SYSTEM ENABLE FAILPOINT $PAUSE;
"

# The warning about the lost connection is not sent to the client.
$CLICKHOUSE_CLIENT -q "
    SET send_logs_level = 'fatal';
    ALTER TABLE t UPDATE value = 2 WHERE 1 SETTINGS mutations_sync = 1;
    SELECT 'the query has finished';
" &

$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $PAUSE PAUSE"

# The mutation is executed and removed. The state is printed after that, so a timeout shows up as a difference with the reference.
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT (SELECT value FROM t) = 2 AND (SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't') = 0")" == "1" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'the value', value FROM t;
    SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't';
    SYSTEM DISABLE FAILPOINT $PAUSE;
"
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT $CONNECTION_LOSS;
    DROP TABLE t SYNC;
"
