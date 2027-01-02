#!/usr/bin/env bash
# Tags: shard

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `serialize_query_plan = 1` a secondary query builds the plans of its shards itself. Memory-bound merging needs
# `Aggregating` as the last step of each of them. A `BlocksMarshalling` step above it used to fail with
# `Logical error: 'Cannot enable memory bound merging because the last step of remote plan is not Aggregating'`.
# `--query_kind=secondary_query` is needed: an initial query never adds `BlocksMarshalling`.
$CLICKHOUSE_CLIENT --query_kind=secondary_query -q "
    CREATE TABLE t_src (k Int64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t_src SELECT number % 4 FROM numbers(100);

    SELECT k, count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_src) GROUP BY k ORDER BY k
    SETTINGS serialize_query_plan = 1, enable_parallel_blocks_marshalling = 1, prefer_localhost_replica = 1,
        optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1;

    DROP TABLE t_src;
"
