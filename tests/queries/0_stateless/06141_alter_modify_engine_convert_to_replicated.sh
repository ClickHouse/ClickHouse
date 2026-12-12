#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-ordinary-database, no-shared-merge-tree
# no-replicated-database, no-ordinary-database, no-shared-merge-tree: `ATTACH ... AS REPLICATED` needs a MergeTree table in an Atomic database.

# A table whose engine was changed by `ALTER TABLE ... MODIFY ENGINE` remembers the levels of the parts of its
# previous engines and does not trust them. When such a table is converted to a replicated one, what it remembers
# must not get into the names of its parts: another replica does not know it, and every replica computes the name
# of a merged part from the names of the source parts. The merge of the converted table used to get a level above
# the levels of the previous engines, and the other replica could not execute it (`BAD_DATA_PART_NAME`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function parts()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT '$1', name, rows FROM system.parts
        WHERE database = currentDatabase() AND table = '$2' AND active ORDER BY name"
}

function wait_for_writable()
{
    while [[ $($CLICKHOUSE_CLIENT --query "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'") != "0" ]]
    do
        sleep 0.1
    done
}

$CLICKHOUSE_CLIENT --query "
    SET allow_experimental_alter_modify_engine = 1;
    -- A block that is merged on insert gets a non-zero level, and the test shows the levels.
    SET optimize_on_insert = 0;

    CREATE TABLE t_converted (k UInt64, v UInt64) ENGINE = MergeTree PARTITION BY k ORDER BY k;
    INSERT INTO t_converted VALUES (1, 100), (1, 200);
    OPTIMIZE TABLE t_converted PARTITION 1 FINAL;

    ALTER TABLE t_converted MODIFY ENGINE = ReplacingMergeTree(v);
    DETACH TABLE t_converted SYNC;
    ATTACH TABLE t_converted;

    -- The second partition is merged by the new engine.
    INSERT INTO t_converted VALUES (2, 100), (2, 200);
    OPTIMIZE TABLE t_converted PARTITION 2 FINAL;
"

# The part of the first partition was merged by `MergeTree`: it has two rows with the same key.
parts "ReplacingMergeTree" t_converted
$CLICKHOUSE_CLIENT --query "SELECT 'FINAL', count() FROM t_converted FINAL"

$CLICKHOUSE_CLIENT --query "
    DETACH TABLE t_converted SYNC;
    ATTACH TABLE t_converted AS REPLICATED;
"

# The table is read-only until its metadata is in Keeper, and its parts still have their old names.
parts "not restored" t_converted
$CLICKHOUSE_CLIENT --query "SELECT 'FINAL', count() FROM t_converted FINAL"

$CLICKHOUSE_CLIENT --query "SYSTEM RESTORE REPLICA t_converted"

# The part of the previous engine comes back with level 0, the part that is merged by the new engine with level 1.
parts "restored" t_converted
$CLICKHOUSE_CLIENT --query "SELECT 'FINAL', count() FROM t_converted FINAL"

zookeeper_path=$($CLICKHOUSE_CLIENT --query "SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't_converted'")

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_peer (k UInt64, v UInt64)
    ENGINE = ReplicatedReplacingMergeTree('$zookeeper_path', 'peer_{database}', v) PARTITION BY k ORDER BY k;

    SYSTEM SYNC REPLICA t_peer;

    -- Every partition has one part, so nothing is merged in the background, and this is the only merge.
    OPTIMIZE TABLE t_converted PARTITION 1 FINAL;

    -- The other replica executes the merge. It does not finish if the replicas disagree about the name of the merged part.
    SYSTEM SYNC REPLICA t_peer;
"

parts "merged" t_converted
parts "merged on the other replica" t_peer

$CLICKHOUSE_CLIENT --query "
    SELECT 'queue of the other replica', count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_peer';
    SELECT 'rows', * FROM t_converted ORDER BY k;
    SELECT 'rows of the other replica', * FROM t_peer ORDER BY k;
"

# After `SYSTEM RESTORE REPLICA` no active part has a level of a previous engine. The table knows it when it is
# loaded next time: the parts that are merged are not merged again.
$CLICKHOUSE_CLIENT --query "
    DETACH TABLE t_converted SYNC;
    ATTACH TABLE t_converted;
"
wait_for_writable t_converted

$CLICKHOUSE_CLIENT --query "
    OPTIMIZE TABLE t_converted FINAL SETTINGS optimize_skip_merged_partitions = 1;
    SYSTEM SYNC REPLICA t_peer;
"

parts "loaded again" t_converted
parts "the other replica" t_peer

$CLICKHOUSE_CLIENT --query "
    SELECT 'FINAL', count() FROM t_converted FINAL;
    DROP TABLE t_peer SYNC;
    DROP TABLE t_converted SYNC;
"
