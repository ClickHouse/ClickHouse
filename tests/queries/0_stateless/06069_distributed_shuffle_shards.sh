#!/usr/bin/env bash
# Tags: shard, no-parallel-replicas

# `ReadFromRemote` creates the sources of the shards in random order. Every shard must still be read exactly once,
# the memory efficient merge of two-level aggregation results must still get the buckets of each shard in order,
# and `WITH TOTALS` completed on the shards must still return the totals of the first shard.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The table has 4 parts, so that a shard reads it with several streams: with a single stream, the shards never
# convert to two-level aggregation.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS shuffle_shards_local;
    CREATE TABLE shuffle_shards_local (x UInt64) ENGINE = MergeTree ORDER BY x;
    SYSTEM STOP MERGES shuffle_shards_local;
    INSERT INTO shuffle_shards_local SELECT number FROM numbers(0, 25000);
    INSERT INTO shuffle_shards_local SELECT number FROM numbers(25000, 25000);
    INSERT INTO shuffle_shards_local SELECT number FROM numbers(50000, 25000);
    INSERT INTO shuffle_shards_local SELECT number FROM numbers(75000, 25000);
"

# 10 shards, all on localhost, so every shard reads the whole local table. With `prefer_localhost_replica = 0`
# every shard is read by `ReadFromRemote`.
DIST="remote('127.0.0.{1..10}', currentDatabase(), shuffle_shards_local)"

# Prints whether `ReadFromRemote` logged that it shuffled the shards.
function was_shuffled()
{
    local count
    count=$($CLICKHOUSE_CLIENT --send_logs_level trace -q "$1" 2>&1 >/dev/null \
        | grep -cE 'Reading from [0-9]+ shards in random order')
    if [ "$count" -gt 0 ]; then echo "shuffled"; else echo "not shuffled"; fi
}

echo "plain read"
was_shuffled "SELECT count() FROM $DIST SETTINGS prefer_localhost_replica = 0 FORMAT Null"

echo "every shard is read once"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), uniqExact(_shard_num), min(_shard_num), max(_shard_num)
    FROM $DIST
    SETTINGS prefer_localhost_replica = 0"

# The key must be wider than 16 bits: key8 and key16 aggregation can't convert to two-level.
# A key that ends up in more than one merged bucket shows up as more than 5000 groups, or as a count other than 200.
AGGREGATION="
    SELECT count(), min(c), max(c), sum(s)
    FROM
    (
        SELECT x % toUInt64(5000) AS k, count() AS c, sum(x) AS s
        FROM $DIST
        GROUP BY k
    )
    SETTINGS prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 1,
        group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, optimize_aggregation_in_order = 0,
        max_threads = 4, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1"

echo "two-level aggregation"
for _ in {1..3}; do
    $CLICKHOUSE_CLIENT -q "$AGGREGATION"
done | sort -u

# The initiator merges the two-level data bucket by bucket (`Aggregator::mergeBlocks` logs the bucket number).
# Several distinct bucket numbers show that the shards sent two-level data.
buckets=$($CLICKHOUSE_CLIENT --send_logs_level trace -q "$AGGREGATION" 2>&1 >/dev/null \
    | grep -oE 'Merging partially aggregated blocks \(bucket = [0-9]+\)' | sort -u | wc -l)
if [ "$buckets" -gt 1 ]; then echo "merged several buckets"; else echo "merged $buckets buckets"; fi

# Every shard has different totals: shardNum() * 100000. The totals of the first shard (100000) are returned.
# TabSeparated prints the totals as the last line.
TOTALS="
    SELECT x % toUInt64(2) AS k, sum(shardNum())
    FROM $DIST
    GROUP BY k WITH TOTALS
    SETTINGS distributed_group_by_no_merge = 1, prefer_localhost_replica = 0
    FORMAT TabSeparated"

echo "totals completed on the shards"
for _ in {1..5}; do
    $CLICKHOUSE_CLIENT -q "$TOTALS" | tail -n 1
done | sort -u
was_shuffled "$TOTALS"

$CLICKHOUSE_CLIENT -q "DROP TABLE shuffle_shards_local"
