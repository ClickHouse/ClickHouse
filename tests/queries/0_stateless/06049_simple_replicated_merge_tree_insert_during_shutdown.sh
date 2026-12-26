#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the table is detached and attached.
# no-parallel, no-fasttest: the test enables fail points.

# An INSERT gets to its transaction in Keeper after the shutdown of the table has started: here the table is detached
# while the query finds out that its transaction was not committed. The query fails with the same error
# as an INSERT into `ReplicatedMergeTree` does, `TABLE_IS_READ_ONLY`: nothing was written, and the query can be repeated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CONNECTION_LOSS=simple_replicated_merge_tree_connection_loss_before_commit
PAUSE=simple_replicated_merge_tree_pause_before_checking_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $CONNECTION_LOSS; SYSTEM DISABLE FAILPOINT $PAUSE"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;

    SYSTEM ENABLE FAILPOINT $CONNECTION_LOSS;
    SYSTEM ENABLE FAILPOINT $PAUSE;
"

# The transaction of the query is not sent to Keeper, and the query stops before it finds it out.
# The warning about the lost connection is not sent to the client.
$CLICKHOUSE_CLIENT -q "
    SET send_logs_level = 'fatal';
    INSERT INTO t VALUES (1);
" 2>&1 | grep -o "Table is in readonly mode due to shutdown\|(TABLE_IS_READ_ONLY)" &

$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $PAUSE PAUSE"

# The table is shut down before it is removed from the database. The query can wait until the table is not in use.
$CLICKHOUSE_CLIENT -q "DETACH TABLE t" &

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    [ "$($CLICKHOUSE_CLIENT -q "EXISTS TABLE t")" == "0" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE"
wait

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    SYSTEM DISABLE FAILPOINT $CONNECTION_LOSS;

    ATTACH TABLE t;
    SELECT 'rows', count() FROM t;

    INSERT INTO t VALUES (1);
    SELECT 'rows', count() FROM t;

    DROP TABLE t SYNC;
"
