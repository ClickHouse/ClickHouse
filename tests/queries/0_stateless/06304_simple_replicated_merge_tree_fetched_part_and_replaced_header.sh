#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates three replicas of a table in one server and reads the nodes of the table by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# A replica fetches a merged part, and the only replica that has the part is removed while the fetch is in progress.
# Then another replica, which has the source parts, becomes the first one that has produced the part: it merges the parts
# by itself and writes its checksums to the common set of parts. The merge is not deterministic here (the default of a column
# is a random number), so the fetched part is not the part of the common set anymore.
# The first replica must not register itself as having the part with what it has fetched: it obtains the part again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PAUSE=simple_replicated_merge_tree_pause_before_adding_fetched_part
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE"' EXIT

# The path of the tables in Keeper, as the `{database}` macro in the engine arguments expands it.
TABLE_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

for i in 1 2 3; do
    $CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
        DROP TABLE IF EXISTS r$i SYNC;
        CREATE TABLE r$i (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r$i') ORDER BY k
            SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;
    "
done

$CLICKHOUSE_CLIENT -q "
    -- The second replica obtains nothing for now, and the third one has the source parts.
    SYSTEM STOP FETCHES r2;
    SYSTEM STOP MERGES r2;

    INSERT INTO r1 VALUES (1);
    INSERT INTO r1 VALUES (2);

    SYSTEM SYNC REPLICA r3;
    SYSTEM STOP FETCHES r3;
    SYSTEM STOP MERGES r3;

    -- The merge on the first replica writes random numbers into the new column.
    ALTER TABLE r1 ADD COLUMN v UInt64 DEFAULT rand64() SETTINGS alter_sync = 2;
    OPTIMIZE TABLE r1 FINAL SETTINGS alter_sync = 1;

    -- The second replica fetches the merged part and stops before it adds the part to its working set.
    SYSTEM ENABLE FAILPOINT $PAUSE;
    SYSTEM START FETCHES r2;
    SYSTEM WAIT FAILPOINT $PAUSE PAUSE;

    -- The only replica that has the merged part is removed, and the third replica merges the parts by itself.
    DROP TABLE r1 SYNC;
    SYSTEM START MERGES r3;
    SYSTEM SYNC REPLICA r3;

    SYSTEM DISABLE FAILPOINT $PAUSE;
"

# The replica finds out that its part is not the part of the common set, and writes an error message about it to the log.
# It can be done by the query, so the messages of the server are not sent to the client.
$CLICKHOUSE_CLIENT --send_logs_level fatal -q "SYSTEM SYNC REPLICA r2"

# The second replica registers itself for the part when it has the part of the common set: then two replicas are registered for it
# (the value of the node of the part has the number of the replicas, and then their names).
REPLICAS_OF_PART="SELECT extract(value, 'replicas: ([0-9]+)') FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all' AND name = 'all_0_1_1'"
for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT -q "$REPLICAS_OF_PART")" == "2" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'replicas registered for the part', ($REPLICAS_OF_PART);
    SELECT 'parts', (SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active),
        (SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r3' AND active);
    SELECT 'the replicas have the same data',
        (SELECT groupArray(v) FROM (SELECT v FROM r2 ORDER BY k)) = (SELECT groupArray(v) FROM (SELECT v FROM r3 ORDER BY k));

    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
"
