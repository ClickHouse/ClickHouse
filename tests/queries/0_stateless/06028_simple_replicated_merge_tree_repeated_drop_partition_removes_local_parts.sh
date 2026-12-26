#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test pauses the only replica of the table.
# no-parallel, no-fasttest: the test enables a fail point.

# `DROP PARTITION` returns when the replica of the query does not have the data of the partition.
# If the parts are already removed from the common set of parts by another query and the replica has not processed it yet,
# a repeated `DROP PARTITION` has nothing to remove from the common set, but it processes the earlier removal before it returns.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=simple_replicated_merge_tree_pause_before_processing_removed_ranges
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;

    INSERT INTO t VALUES (1);
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The first query is paused when the part is removed from the common set of parts, and the replica still has it.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t DROP PARTITION tuple()" &

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    SELECT 'rows while the first query is paused', count() FROM t;
"

# The second query has nothing to remove from the common set of parts. It waits until the replica has removed the part.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE t DROP PARTITION tuple();
    SELECT 'rows after the second query', count() FROM t;
" &
SECOND_QUERY_PID=$!

# The first query continues when both queries are waiting (or when the second query is finished, which it must not be).
for _ in {1..600}
do
    kill -0 "$SECOND_QUERY_PID" 2>/dev/null || break
    WAITING_QUERIES=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.processes
        WHERE current_database = currentDatabase() AND query LIKE '%ALTER TABLE t DROP PARTITION%' AND query NOT LIKE '%system.processes%' AND elapsed > 1")
    [ "$WAITING_QUERIES" == "2" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait

$CLICKHOUSE_CLIENT -q "DROP TABLE t SYNC"
