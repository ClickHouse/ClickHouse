#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: a replica of the table is created with the name of a removed one, and the nodes of the table are read by its path.
# no-parallel, no-fasttest: the test enables a fail point.

# A replica is created with the name of a removed replica. It does not have the parts of the removed replica,
# so the name is removed from the parts of the common set before the replica is created.
# If the parts are merged at that moment, the result of the merge inherits the name, and it is removed from there as well.
# The nodes of the registrations of the source parts remain for a while after the merge, so the transaction
# that removes the name has to check that the parts are still in the common set: otherwise it would succeed,
# and the new replica would be counted as having the rows of the merged part that it does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PAUSE=simple_replicated_merge_tree_pause_before_removing_replica_from_parts
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE"' EXIT

# The path of the tables in Keeper, as the `{database}` macro in the engine arguments expands it.
TABLE_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

# The replicas do not assign merges in background: the only merge is the one of the `OPTIMIZE` query below.
function create_second_replica()
{
    $CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
        CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'replica_two') ORDER BY key
            SETTINGS max_replicated_merges_in_queue = 0"
}

# The value of the node has the number of these replicas, and then their names.
function number_of_replicas_with_sources_of_merged_part()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT 'number of replicas with sources of the merged part, $1', extract(value, 'replicas with sources: ([0-9]+)')
        FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all' AND name = 'all_0_1_1'"
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'replica_one') ORDER BY key
        SETTINGS max_replicated_merges_in_queue = 0;
"
create_second_replica

$CLICKHOUSE_CLIENT -q "
    INSERT INTO r1 VALUES (1);
    INSERT INTO r1 VALUES (2);
    SYSTEM SYNC REPLICA r2;

    -- The second replica is removed, and it remains registered for the parts.
    DROP TABLE r2 SYNC;

    SELECT 'registrations', part, groupArray(name)
    FROM (SELECT substring(path, length('$TABLE_PATH') + 2) AS part, name FROM system.zookeeper
        WHERE path IN ('$TABLE_PATH/part_replicas/all/all_0_0_0', '$TABLE_PATH/part_replicas/all/all_1_1_0') ORDER BY part, name)
    GROUP BY part ORDER BY part;

    SYSTEM ENABLE FAILPOINT $PAUSE;
"

# The replica is created again: the query has read the parts, and it stops before the transaction that removes the name from them.
create_second_replica &

$CLICKHOUSE_CLIENT -q "
    SYSTEM WAIT FAILPOINT $PAUSE PAUSE;

    -- The parts are merged: the merged part inherits the replicas that are registered for both of its source parts.
    OPTIMIZE TABLE r1 FINAL;
"
number_of_replicas_with_sources_of_merged_part 'the name is not removed yet'

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE"
wait

# The new replica does not have the rows of the merged part until it fetches the part.
number_of_replicas_with_sources_of_merged_part 'the replica is created'

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r2;
    SELECT 'rows of the new replica', count(), sum(key) FROM r2;
    SELECT 'registrations of the merged part', groupArray(name)
    FROM (SELECT name FROM system.zookeeper WHERE path = '$TABLE_PATH/part_replicas/all/all_0_1_1' ORDER BY name);

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
