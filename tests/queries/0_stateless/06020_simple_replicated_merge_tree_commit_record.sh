#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test reads the nodes of the table in Keeper by its path.
# no-parallel, no-fasttest: the test enables fail points.

# Every transaction that allocates block numbers writes its first block number to the record of the last transaction of the replica.
# When the connection with Keeper is lost during a transaction, the replica finds out from the record if the transaction was committed:
# if the response was lost, the query is not done once more, and if the request was lost, the query is done.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAST_COMMIT="SELECT value FROM system.zookeeper WHERE path = '/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/replicas/r1' AND name = 'last_commit'"

REQUEST_IS_LOST=simple_replicated_merge_tree_connection_loss_before_commit
RESPONSE_IS_LOST=simple_replicated_merge_tree_connection_loss_after_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $REQUEST_IS_LOST; SYSTEM DISABLE FAILPOINT $RESPONSE_IS_LOST"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    -- The replica writes a warning when the connection is lost.
    SET send_logs_level = 'fatal';

    DROP TABLE IF EXISTS t SYNC;

    CREATE TABLE t (p UInt8, key UInt64, value UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1')
    PARTITION BY p ORDER BY key;

    SELECT 'a new replica', ($LAST_COMMIT) = '';

    INSERT INTO t VALUES (0, 0, 0);
    SELECT 'INSERT', ($LAST_COMMIT);

    SYSTEM ENABLE FAILPOINT $RESPONSE_IS_LOST;
    INSERT INTO t VALUES (1, 1, 1);
    SELECT 'INSERT, the response is lost', ($LAST_COMMIT);

    SYSTEM ENABLE FAILPOINT $REQUEST_IS_LOST;
    INSERT INTO t VALUES (2, 2, 2);
    SELECT 'INSERT, the request is lost', ($LAST_COMMIT);

    SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name;

    SYSTEM ENABLE FAILPOINT $RESPONSE_IS_LOST;
    ALTER TABLE t UPDATE value = value + 10 WHERE p = 0 SETTINGS mutations_sync = 2;
    SELECT 'mutation, the response is lost', ($LAST_COMMIT);

    SYSTEM ENABLE FAILPOINT $REQUEST_IS_LOST;
    ALTER TABLE t UPDATE value = value + 100 WHERE p = 1 SETTINGS mutations_sync = 2;
    SELECT 'mutation, the request is lost', ($LAST_COMMIT);

    SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't';
    SELECT p, value FROM t ORDER BY p;

    SYSTEM ENABLE FAILPOINT $RESPONSE_IS_LOST;
    ALTER TABLE t DROP PARTITION 0;
    SELECT 'DROP PARTITION, the response is lost', ($LAST_COMMIT);

    SYSTEM ENABLE FAILPOINT $REQUEST_IS_LOST;
    ALTER TABLE t DROP PARTITION 2;
    SELECT 'DROP PARTITION, the request is lost', ($LAST_COMMIT);

    SELECT p, value FROM t ORDER BY p;

    DROP TABLE t SYNC;
"
