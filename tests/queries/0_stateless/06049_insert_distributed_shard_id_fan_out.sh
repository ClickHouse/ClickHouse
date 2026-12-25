#!/usr/bin/env bash
# An `INSERT SELECT` into a `Distributed` table keeps the `max_insert_threads` fan-out to several `DistributedSink`s
# when its write stays on this server, see `InsertDependenciesBuilder::distributedWriteIsInsensitiveToFanOut`. With
# `insert_shard_id` only that shard is written, so a cluster with a remote shard keeps the fan-out as well when the
# write is pinned to its local shard, and collapses to one sink when it is pinned to the remote one.
# The insert block size is pinned because `optimize_trivial_insert_select` reads the source in blocks of
# `min_insert_block_size_rows`, which would otherwise yield a single stream for the whole source.

set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INSERT_SETTINGS=(
    --max_threads=4 --max_insert_threads=4 --max_block_size=10000
    --max_threads_min_free_memory_per_thread=0 --max_insert_threads_min_free_memory_per_thread=0
    --use_concurrency_control_for_max_threads=0 --use_strict_insert_block_limits=0 --deduplicate_insert=disable
    --async_insert=0 --parallel_distributed_insert_select=0 --prefer_localhost_replica=1
    --max_insert_block_size=10000 --min_insert_block_size_rows=10000 --min_insert_block_size_bytes=0
)

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE local_06049 (n UInt64) ENGINE = MergeTree ORDER BY tuple();
    -- Shard 1 is local, shard 2 is remote.
    CREATE TABLE dist_06049 (n UInt64) ENGINE = Distributed(test_unavailable_shard, currentDatabase(), local_06049, n);
"

for shard_id in 1 2; do
    echo "insert_shard_id = $shard_id"
    $CLICKHOUSE_CLIENT "${INSERT_SETTINGS[@]}" --insert_shard_id="$shard_id" -q \
        "EXPLAIN PIPELINE INSERT INTO dist_06049 SELECT number FROM numbers_mt(100000)" \
        | grep -c "DistributedSink" || true
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE dist_06049;
    DROP TABLE local_06049;
"
