#!/usr/bin/env bash

# Checks that a `GROUP BY` the plan moves to the device returns what the CPU returns at the boundaries of what it takes:
# an `arrayJoin` left in the expression below the aggregation, a `PREWHERE` with an argument the device computes and a
# `HAVING`, compact parts written without `compress_per_column_in_compact_parts`, whose blocks hold every column of a
# granule, a sorting key `DESC` over parts that hold the same keys, a part of a codec the table had before an `ALTER`,
# which the device does not expand, and a table of no rows.
#
# Where the build has no GPU support, or the machine no usable device, both sides of every comparison run on the CPU,
# as in `05176_gpu_aggregation_group_by_sum`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE gpu_plan_wide (k UInt8, v UInt64)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
    INSERT INTO gpu_plan_wide SELECT number % 3, number FROM numbers(100000);

    CREATE TABLE gpu_plan_compact_shared (v UInt64, pad UInt64)
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, index_granularity = 2,
        compress_per_column_in_compact_parts = 0;
    INSERT INTO gpu_plan_compact_shared SELECT number + 1, number + 101 FROM numbers(100000);

    CREATE TABLE gpu_plan_reverse (k UInt64, v UInt64)
    ENGINE = MergeTree ORDER BY k DESC
    SETTINGS allow_experimental_reverse_key = 1, index_granularity = 1, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
    SYSTEM STOP MERGES gpu_plan_reverse;
    INSERT INTO gpu_plan_reverse VALUES (1, 10), (2, 20), (3, 30);
    INSERT INTO gpu_plan_reverse VALUES (1, 10), (2, 20), (3, 30);

    -- The part keeps the blocks of the codec before the \`ALTER\`, which makes no mutation.
    CREATE TABLE gpu_plan_codec_history (k UInt8, v UInt64 CODEC(Delta, LZ4))
    ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
    INSERT INTO gpu_plan_codec_history SELECT number % 3, number + 1 FROM numbers(100000);
    ALTER TABLE gpu_plan_codec_history MODIFY COLUMN v UInt64 CODEC(LZ4);

    CREATE TABLE gpu_plan_empty (k UInt8, v UInt64)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
"

GPU_SETTINGS=()
if [ "$($CLICKHOUSE_CLIENT --query "SELECT value FROM system.build_options WHERE name = 'USE_GPU'")" == "1" ]; then
    PROBE_ERROR=$($CLICKHOUSE_CLIENT --allow_experimental_gpu_aggregation 1 \
        --query "SELECT sum(v) FROM gpu_plan_wide" 2>&1 > /dev/null)
    if [ -z "$PROBE_ERROR" ]; then
        GPU_SETTINGS=(--allow_experimental_gpu_aggregation 1 --gpu_aggregation_readers 1)
    elif [[ "$PROBE_ERROR" != *"Cannot aggregate on a GPU"* ]]; then
        echo "$PROBE_ERROR"
    fi
fi

function compare_with_cpu()
{
    local query="$1"
    shift
    local on_cpu
    local on_gpu

    on_cpu=$($CLICKHOUSE_CLIENT "$@" --query "SELECT count(), sum(cityHash64(*)) FROM ($query)" 2>&1)
    on_gpu=$($CLICKHOUSE_CLIENT "$@" "${GPU_SETTINGS[@]}" --query "SELECT count(), sum(cityHash64(*)) FROM ($query)" 2>&1)

    if [ "$on_cpu" == "$on_gpu" ]; then
        echo "ok"
    else
        echo "MISMATCH for '$query': $on_cpu on the CPU, $on_gpu on the GPU"
    fi
}

# The rows an `arrayJoin` makes count even where nothing reads its result.
compare_with_cpu "SELECT sum(v) FROM (SELECT v, arrayJoin([1, 2]) AS ignored FROM gpu_plan_wide)" --query_plan_lower_array_join_function 0
compare_with_cpu "SELECT k, sum(v) FROM (SELECT k, v, arrayJoin([1, 2]) AS ignored FROM gpu_plan_wide) GROUP BY k" --query_plan_lower_array_join_function 0
compare_with_cpu "SELECT k, sum(v + 1) AS s, count() FROM gpu_plan_wide PREWHERE v > 1 GROUP BY k HAVING s > 5"
# Not the implicit projection of the part, which would leave the aggregation nothing to read.
compare_with_cpu "SELECT sum(v) FROM gpu_plan_compact_shared" --optimize_use_implicit_projections 0
compare_with_cpu "SELECT sum(pad) FROM gpu_plan_compact_shared" --optimize_use_implicit_projections 0
compare_with_cpu "SELECT k, sum(v) FROM gpu_plan_reverse GROUP BY k"
compare_with_cpu "SELECT k, sum(v), max(v) FROM gpu_plan_codec_history GROUP BY k"
compare_with_cpu "SELECT sum(v), count() FROM gpu_plan_empty"
compare_with_cpu "SELECT k, sum(v) FROM gpu_plan_empty GROUP BY k"
