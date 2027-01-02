#!/usr/bin/env bash
# Tags: shard

# An unbounded STREAM from a `Distributed` table is processed in stages: up to an intermediate stage on the shards
# (several shards with `LIMIT`), and from the stage the shards return on the initiator, also by a local replica.
# The read from the shards may never end: `UNION ALL` must not narrow it, and `DISTINCT` and `LIMIT BY` must not spill.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE src (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $STREAMING_TABLE_SETTINGS;
    INSERT INTO src VALUES (1), (2);
    CREATE TABLE d (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), src);
    CREATE TABLE d2 (a UInt64) ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), src);
"

OPTS=(--exact_rows_before_limit=0 --max_execution_time=60)

for prefer_localhost_replica in 0 1; do
    echo "--- prefer_localhost_replica = $prefer_localhost_replica"
    opts=("${OPTS[@]}" "--prefer_localhost_replica=$prefer_localhost_replica")

    echo "one shard, LIMIT"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT a FROM d STREAM LIMIT 2" | sort
    echo "one shard, no LIMIT, WHERE"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT a FROM d STREAM WHERE a = 2 LIMIT 1"
    echo "two shards, LIMIT"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT a FROM d2 STREAM LIMIT 4" | sort
    echo "two shards, DISTINCT"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT DISTINCT a FROM d2 STREAM LIMIT 2" | sort
    echo "two shards, LIMIT BY"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT a FROM d2 STREAM LIMIT 1 BY a LIMIT 2" | sort

    echo "UNION ALL is not narrowed"
    $STREAMING_CLIENT "${opts[@]}" --max_streams_for_union_step=1 -q "
        SELECT * FROM (SELECT a FROM d STREAM UNION ALL SELECT a FROM d STREAM) LIMIT 4" | sort
    echo "DISTINCT does not spill"
    $STREAMING_CLIENT "${opts[@]}" --max_bytes_before_external_distinct=1 -q "
        SELECT DISTINCT a FROM (SELECT a FROM d STREAM) LIMIT 2" | sort
    echo "LIMIT BY does not spill"
    $STREAMING_CLIENT "${opts[@]}" --max_bytes_before_external_limit_by=1 -q "
        SELECT a FROM (SELECT a FROM d STREAM) LIMIT 1 BY a LIMIT 2" | sort

    echo "ORDER BY is rejected"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT a FROM d2 STREAM ORDER BY a LIMIT 1" 2>&1 | grep -o -m1 'ILLEGAL_STREAM'
done

$STREAMING_CLIENT -q "DROP TABLE d2; DROP TABLE d; DROP TABLE src"
