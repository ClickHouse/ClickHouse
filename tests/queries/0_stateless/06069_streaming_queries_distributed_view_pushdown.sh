#!/usr/bin/env bash
# Tags: shard

# A view over a `STREAM` from a `Distributed` table is not pushed down to the shards by
# `optimize_trivial_view_pushdown_to_distributed`: the cursor keyed by the shard number is translated for each shard,
# and an unbounded read from the shards does not starve another input of `UNION ALL`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE src (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $STREAMING_TABLE_SETTINGS;
    INSERT INTO src VALUES (1), (2), (3);
    CREATE TABLE d (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), src);
    CREATE VIEW bounded AS SELECT a FROM d STREAM BOUNDED CURSOR {'1': {'all': {'block_number': 1, 'block_offset': 1}}};
    CREATE VIEW unbounded AS SELECT a FROM d STREAM;
"

for prefer_localhost_replica in 0 1; do
    echo "--- prefer_localhost_replica = $prefer_localhost_replica"
    opts=(--optimize_trivial_view_pushdown_to_distributed=1 --exact_rows_before_limit=0 --max_execution_time=60
        "--prefer_localhost_replica=$prefer_localhost_replica")

    echo "bounded, with a cursor"
    $STREAMING_CLIENT "${opts[@]}" -q "SELECT a FROM bounded" | sort
    echo "unbounded, UNION ALL"
    $STREAMING_CLIENT "${opts[@]}" --max_streams_for_union_step=1 -q "
        SELECT * FROM (SELECT a FROM unbounded UNION ALL SELECT a FROM unbounded) LIMIT 6" | sort
done

$STREAMING_CLIENT -q "DROP VIEW unbounded; DROP VIEW bounded; DROP TABLE d; DROP TABLE src"
