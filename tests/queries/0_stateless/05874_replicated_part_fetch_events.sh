#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-parallel, no-replicated-database, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: `REPLACE PARTITION` and `ATTACH PARTITION FROM` are not supported
# no-parallel: the profile events are global, so other tests must not fetch parts at the same time.
# no-replicated-database: it replaces the ZooKeeper path and the replica name, so r1 and r2 are not replicas of one table.

# `ReplicatedPartFailedFetches` counts the fetches that really failed,
# `ReplicatedPartFetchesNoSourceReplica` counts the fetches that found no active replica with the part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function event()
{
    $CLICKHOUSE_CLIENT -q "SELECT sumIf(value, name = '$1') FROM system.events"
}

# Waits until the event exceeds the given value and prints whether it did.
# The counter itself is polled: a started attempt (`num_tries` in `system.replication_queue`)
# does not mean that the failure has been accounted already.
function wait_for_increase()
{
    local name=$1 before=$2 title=$3 after=$2
    for _ in {1..600}
    do
        after=$(event "$name")
        [[ $after -gt $before ]] && break
        sleep 0.1
    done
    echo "$title: $((after > before))"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY x;
    CREATE TABLE r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY x;
    SYSTEM STOP FETCHES r2;
"

echo "--- the source replica refuses to send the part"
failed_before=$(event ReplicatedPartFailedFetches)
$CLICKHOUSE_CLIENT -q "SYSTEM STOP REPLICATED SENDS r1; INSERT INTO r1 VALUES (1); SYSTEM START FETCHES r2"
wait_for_increase ReplicatedPartFailedFetches "$failed_before" "failed fetches increased"

echo "--- no active replica has the part"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES r2; SYSTEM START REPLICATED SENDS r1; INSERT INTO r1 VALUES (2)"
no_source_before=$(event ReplicatedPartFetchesNoSourceReplica)
$CLICKHOUSE_CLIENT -q "DETACH TABLE r1; SYSTEM START FETCHES r2"
wait_for_increase ReplicatedPartFetchesNoSourceReplica "$no_source_before" "fetches without source replica increased"

echo "--- the source replica refuses to send the part of a replaced partition"
# The source table is dropped before r2 executes `REPLACE_RANGE`, so r2 cannot clone the part locally
# and downloads it from r1 directly, without `fetchPart`.
$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM STOP REPLICATION QUEUES r2;
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO src VALUES (3);
    ALTER TABLE r1 REPLACE PARTITION tuple() FROM src;
    DROP TABLE src SYNC;
    SYSTEM STOP REPLICATED SENDS r1;
"
failed_before=$(event ReplicatedPartFailedFetches)
$CLICKHOUSE_CLIENT -q "SYSTEM START REPLICATION QUEUES r2"
wait_for_increase ReplicatedPartFailedFetches "$failed_before" "failed fetches increased"

$CLICKHOUSE_CLIENT -q "DROP TABLE r2 SYNC; DROP TABLE r1 SYNC"
