#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the mutation is waited for on one replica.
# no-parallel, no-fasttest: the test enables a fail point.

# A query with `apply_mutations_on_fly` takes the parts first and the mutations after that.
# A mutation that is finished in between must be applied on the fly to the parts of the query: they are the parts from before the mutation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_pause_before_mutations_snapshot
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (key UInt64, value UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    INSERT INTO t VALUES (1, 1);

    -- The mutation is not executed until the query has taken the part.
    SYSTEM STOP MERGES t;
    ALTER TABLE t UPDATE value = 2 WHERE 1 SETTINGS mutations_sync = 0;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

$CLICKHOUSE_CLIENT -q "SELECT value FROM t SETTINGS apply_mutations_on_fly = 1" &

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    SYSTEM START MERGES t;
"

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't' AND is_done")" == "1" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
"
wait

$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
