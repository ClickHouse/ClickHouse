#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates two replicas of a table in one server and reads the nodes of the table by its path.
# no-parallel, no-fasttest: the test enables fail points.

# The transaction of an INSERT allocates the block numbers of the parts and registers the replica for the parts, and the parts
# are moved from the temporary directories of the query to their places after that. The other replicas and the queries rely
# on the registration: an INSERT with a quorum counts it, and an INSERT of the same data is skipped as a duplicate.
# So the replica does not lose the data of a part that it is registered for:
# - if the server is stopped in between, the replica finds the temporary directories of the parts by their checksums
#   when it starts, and moves them to their places;
# - if the query fails while the result of its transaction is unknown, the parts are not removed with the query,
#   and the replica moves them to their places in background when it finds out that the transaction was committed;
# - if another replica has stored the same data as the same part meanwhile (an INSERT that is repeated) and has merged
#   or mutated it, the entry of the part is not in the common set anymore, and the replica finds the part by the record
#   that the other replica has made for it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
PARTS_IN_KEEPER="SELECT count() FROM system.zookeeper WHERE path IN ('$TABLE_PATH/parts/1', '$TABLE_PATH/parts/2', '$TABLE_PATH/parts/3')"
PARTS="SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND active"
LOST_PARTS="SELECT 'lost parts', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"

STOP=simple_replicated_merge_tree_insert_stop_after_commit
RESPONSE_IS_LOST=simple_replicated_merge_tree_connection_loss_after_commit
REQUEST_IS_LOST=simple_replicated_merge_tree_connection_loss_before_commit
STATUS_IS_UNKNOWN=simple_replicated_merge_tree_commit_status_remains_unknown
trap '$CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT $STOP;
    SYSTEM DISABLE FAILPOINT $RESPONSE_IS_LOST;
    SYSTEM DISABLE FAILPOINT $REQUEST_IS_LOST;
    SYSTEM DISABLE FAILPOINT $STATUS_IS_UNKNOWN"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (p UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY v;
    CREATE TABLE r2 (p UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY v;

    SELECT 'The server is stopped between the transaction of an INSERT and the move of its parts';

    -- The replicas do not obtain the parts of each other, and the first replica does not find out in background
    -- that it does not have the parts: it is as a server that is stopped.
    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM STOP REPLICATION QUEUES r2;

    INSERT INTO r1 SETTINGS insert_deduplication_token = 'a' VALUES (1, 1);

    SYSTEM ENABLE FAILPOINT $STOP;
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'b' VALUES (1, 2), (2, 3); -- { serverError FAULT_INJECTED }

    SELECT 'parts in Keeper', ($PARTS_IN_KEEPER);
    SELECT 'rows on r1', count() FROM r1;

    -- The client repeats the INSERT on another replica, with a quorum. The data is the data of the parts that the first replica
    -- is registered for, so the second replica stores it as these parts, and the registration of the first replica is counted.
    INSERT INTO r2 SETTINGS insert_deduplication_token = 'b', insert_quorum = 2 VALUES (1, 2), (2, 3);
    SELECT 'parts in Keeper', ($PARTS_IN_KEEPER);
    SELECT 'rows on r2', count() FROM r2;

    -- The second replica is not there when the first replica starts: the first replica has the data by itself.
    DETACH TABLE r2;
    DETACH TABLE r1;
    ATTACH TABLE r1;

    SELECT 'r1', * FROM r1 ORDER BY ALL;
    SELECT 'r1', name, rows FROM ($PARTS AND table = 'r1') ORDER BY name;
    $LOST_PARTS;

    -- The INSERT is repeated on the first replica as well: it is a duplicate.
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'b' VALUES (1, 2), (2, 3);
    SELECT 'rows on r1', count() FROM r1;

    ATTACH TABLE r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', name, rows FROM ($PARTS AND table = 'r2') ORDER BY name;

    SELECT 'The result of the transaction of an INSERT remains unknown, and the transaction was committed';

    SYSTEM ENABLE FAILPOINT $RESPONSE_IS_LOST;
    SYSTEM ENABLE FAILPOINT $STATUS_IS_UNKNOWN;
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'c', send_logs_level = 'fatal' VALUES (3, 4); -- { serverError UNKNOWN_STATUS_OF_INSERT }
    SELECT 'parts in Keeper', ($PARTS_IN_KEEPER);

    -- The replica is registered for the part, and it moves the part to its place.
    SYSTEM SYNC REPLICA r1;
    SELECT 'r1', * FROM r1 ORDER BY ALL;
    SELECT 'r1', name, rows FROM ($PARTS AND table = 'r1') ORDER BY name;

    INSERT INTO r1 SETTINGS insert_deduplication_token = 'c' VALUES (3, 4);
    SELECT 'rows on r1', count() FROM r1;

    SELECT 'The result of the transaction of an INSERT remains unknown, and the transaction was not committed';

    SYSTEM ENABLE FAILPOINT $REQUEST_IS_LOST;
    SYSTEM ENABLE FAILPOINT $STATUS_IS_UNKNOWN;
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'd', send_logs_level = 'fatal' VALUES (3, 5); -- { serverError UNKNOWN_STATUS_OF_INSERT }
    SELECT 'parts in Keeper', ($PARTS_IN_KEEPER);

    SYSTEM SYNC REPLICA r1;
    SELECT 'rows on r1', count() FROM r1;

    -- The data is not in the table, and the INSERT that is repeated is not a duplicate.
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'd' VALUES (3, 5);
    SELECT 'rows on r1', count() FROM r1;

    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', * FROM r2 ORDER BY ALL;
    $LOST_PARTS;

    SELECT 'The parts of an INSERT into many partitions are in the temporary directories';

    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM STOP REPLICATION QUEUES r2;

    -- All parts are added by one transaction.
    SYSTEM ENABLE FAILPOINT $STOP;
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'e', max_partitions_per_insert_block = 0
        SELECT 1000 + number, number FROM numbers(150); -- { serverError FAULT_INJECTED }
    SELECT 'rows on r1', count() FROM r1 WHERE p >= 1000;

    DETACH TABLE r1;
    ATTACH TABLE r1;
    SELECT 'rows on r1', count(), sum(v) FROM r1 WHERE p >= 1000;
    $LOST_PARTS;

    SYSTEM START REPLICATION QUEUES r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows on r2', count(), sum(v) FROM r2 WHERE p >= 1000;

    SELECT 'Another replica stores the same data, mutates it, and it is removed';

    SYSTEM STOP REPLICATION QUEUES r1;
    SYSTEM STOP REPLICATION QUEUES r2;

    SYSTEM ENABLE FAILPOINT $STOP;
    INSERT INTO r1 SETTINGS insert_deduplication_token = 'f' VALUES (4, 6), (4, 7); -- { serverError FAULT_INJECTED }

    -- The second replica stores the data as the part of the first replica, and the part is replaced in the common set
    -- by the result of a mutation at once. What identifies the data of the part is recorded for the first replica.
    INSERT INTO r2 SETTINGS insert_deduplication_token = 'f', insert_quorum = 2 VALUES (4, 6), (4, 7);
    SELECT 'records for r1', count() FROM system.zookeeper WHERE path = '$TABLE_PATH/parts_to_confirm';

    SYSTEM START REPLICATION QUEUES r2;
    ALTER TABLE r2 DELETE IN PARTITION 4 WHERE v = 7 SETTINGS mutations_sync = 1;
    SELECT 'r2', * FROM r2 WHERE p = 4;
    DROP TABLE r2 SYNC;

    -- The first replica finds its part in the temporary directory, although the entry of the part is not in the common set,
    -- and it applies the mutation to the part: nobody else has the data.
    DETACH TABLE r1;
    ATTACH TABLE r1;
    SYSTEM SYNC REPLICA r1;
    SELECT 'r1', * FROM r1 WHERE p = 4;
    SELECT 'records for r1', count() FROM system.zookeeper WHERE path = '$TABLE_PATH/parts_to_confirm';
    SELECT 'rows on r1', count() FROM r1;
    $LOST_PARTS;

    DROP TABLE r1 SYNC;
"
