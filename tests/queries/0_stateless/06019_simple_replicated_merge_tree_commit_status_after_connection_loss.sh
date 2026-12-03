#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads its nodes in Keeper by the path.
# no-parallel, no-fasttest: the test enables fail points.

# The connection with Keeper is lost while an INSERT adds its part to the common set of parts: the transaction is committed,
# but the replica does not know it. Before the replica finds it out, another replica removes the data,
# so the part is not in the common set anymore. The INSERT must not be done once more: it was done before the data was removed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PARTS="SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/parts/all' AND name = 'all_0_0_0'"

FAILPOINT_LOSS=simple_replicated_merge_tree_connection_loss_after_commit
FAILPOINT_CHECK=simple_replicated_merge_tree_pause_before_checking_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_CHECK; SYSTEM DISABLE FAILPOINT $FAILPOINT_LOSS"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    -- The second replica only removes the data.
    SYSTEM STOP FETCHES r2;

    SYSTEM ENABLE FAILPOINT $FAILPOINT_LOSS;
    SYSTEM ENABLE FAILPOINT $FAILPOINT_CHECK;
"

# The replica writes a warning about the lost connection, and it is not sent to the client.
$CLICKHOUSE_CLIENT -q "SET send_logs_level = 'fatal'; INSERT INTO r1 VALUES (1)" &

$CLICKHOUSE_CLIENT -q "
    -- The part is in the common set, and the first replica is about to find out if its transaction was committed.
    SYSTEM WAIT FAILPOINT $FAILPOINT_CHECK PAUSE;
    SELECT 'the part is in the common set', ($PARTS);

    ALTER TABLE r2 DROP PARTITION tuple();
    SELECT 'the part is in the common set after the removal', ($PARTS);

    SYSTEM DISABLE FAILPOINT $FAILPOINT_CHECK;
"

wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT $FAILPOINT_LOSS;
    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;

    SELECT 'rows on the first replica', count() FROM r1;
    SELECT 'rows on the second replica', count() FROM r2;

    -- The data was removed, so it can be inserted again.
    INSERT INTO r1 VALUES (1);
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows after the data is inserted again', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
