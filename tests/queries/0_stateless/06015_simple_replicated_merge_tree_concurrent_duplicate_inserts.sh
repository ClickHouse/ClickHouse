#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about another table engine.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Concurrent inserts of the same blocks into one replica. A part is moved to its place before it is added to the common set of parts,
# with a name that has the next block number. If the block is a duplicate, the block number is not allocated,
# and the next query chooses the same name: it must not happen while the part of the previous query still has this name.

CH="$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1"

$CH -q "DROP TABLE IF EXISTS t SYNC"
$CH -q "
    CREATE TABLE t (key UInt64, thread UInt64)
    ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r1')
    ORDER BY key"

THREADS=6
BLOCKS=30

function insert_thread()
{
    local id=$1
    local queries=""
    for i in $(seq 1 $BLOCKS); do
        # The first block is inserted by every thread, so it is a duplicate for all threads but one. The second block is unique.
        queries+="INSERT INTO t VALUES ($i, 0); INSERT INTO t VALUES ($i, $id);"
    done
    $CH -q "$queries"
}

for id in $(seq 1 $THREADS); do
    insert_thread "$id" &
done
wait

$CH -q "SELECT count(), uniqExact(key, thread), countIf(thread = 0) FROM t"

$CH -q "DROP TABLE t SYNC"
