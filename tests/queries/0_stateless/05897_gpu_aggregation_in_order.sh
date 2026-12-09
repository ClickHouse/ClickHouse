#!/usr/bin/env bash

# Checks that a `GROUP BY` on the device of the first columns of the primary key, of parts that cover ranges of them that
# do not overlap, groups each batch on its own in the order of the keys (`CudfSortedGroupBy`), and returns what the CPU
# returns: with groups that go on from a batch to the next and over many batches, with a filter that leaves out the
# first and the last rows of batches, and of two keys. Of parts that overlap, it does not group in order.
#
# Where the build has no GPU support, or the machine no usable device, both sides of every comparison run on the CPU,
# as in `05176_gpu_aggregation_group_by_sum`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Integers only, so that every result is exact on both paths whatever order the rows are added in. Each insert is a part
# of its own, of a range of `k` of its own; the merges are stopped, so that the parts stay as they are.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE gpu_in_order (k UInt64, j UInt32, v Int64)
    ENGINE = MergeTree ORDER BY (k, j) SETTINGS index_granularity = 1000, min_bytes_for_wide_part = 0;
    SYSTEM STOP MERGES gpu_in_order;
    -- 7 rows a group of \`k\`, which go on over the granules, and a group of 300000 rows, over many batches.
    INSERT INTO gpu_in_order SELECT intDiv(number, 7), number % 7, toInt64(number) - 500000 FROM numbers(1000000);
    INSERT INTO gpu_in_order SELECT 1000000 + if(number < 300000, 0, intDiv(number, 3)), number % 5, toInt64(number % 1000) FROM numbers(1000000);
    INSERT INTO gpu_in_order SELECT 2000000 + intDiv(number, 11), number % 11, -toInt64(number) FROM numbers(1000000);

    CREATE TABLE gpu_overlapping (k UInt64, v Int64)
    ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1000, min_bytes_for_wide_part = 0;
    SYSTEM STOP MERGES gpu_overlapping;
    INSERT INTO gpu_overlapping SELECT intDiv(number, 3), toInt64(number) FROM numbers(500000);
    INSERT INTO gpu_overlapping SELECT intDiv(number, 5), toInt64(number) FROM numbers(500000);
"

GPU_SETTINGS=()
if [ "$($CLICKHOUSE_CLIENT --query "SELECT value FROM system.build_options WHERE name = 'USE_GPU'")" == "1" ]; then
    PROBE_ERROR=$($CLICKHOUSE_CLIENT --allow_experimental_gpu_aggregation 1 \
        --query "SELECT sum(v) FROM gpu_in_order" 2>&1 > /dev/null)
    if [ -z "$PROBE_ERROR" ]; then
        GPU_SETTINGS=(--allow_experimental_gpu_aggregation 1 --gpu_aggregation_batch_bytes 65536)
    elif [[ "$PROBE_ERROR" != *"Cannot aggregate on a GPU"* ]]; then
        echo "$PROBE_ERROR"
    fi
fi

function compare_with_cpu()
{
    local query="$1"
    local on_cpu
    local on_gpu

    on_cpu=$($CLICKHOUSE_CLIENT --query "SELECT count(), sum(cityHash64(*)) FROM ($query)")
    on_gpu=$($CLICKHOUSE_CLIENT "${GPU_SETTINGS[@]}" --query "SELECT count(), sum(cityHash64(*)) FROM ($query)")

    if [ "$on_cpu" == "$on_gpu" ]; then
        echo "ok"
    else
        echo "MISMATCH for '$query': $on_cpu on the CPU, $on_gpu on the GPU"
    fi
}

# Whether the plan on the device groups in order: always as expected where the device does not run it.
function check_in_order()
{
    local query="$1"
    local expected="$2"
    if [ ${#GPU_SETTINGS[@]} -eq 0 ]; then
        echo "$expected"
        return
    fi
    if $CLICKHOUSE_CLIENT "${GPU_SETTINGS[@]}" --query "EXPLAIN $query" | grep -q "Method: in the order of the keys"; then
        echo "in order"
    else
        echo "not in order"
    fi
}

check_in_order "SELECT k, sum(v) FROM gpu_in_order GROUP BY k" "in order"
compare_with_cpu "SELECT k, count(), sum(v), min(v), max(j), avg(v) FROM gpu_in_order GROUP BY k"
# A filter that leaves out rows at the ends of the batches, and the groups a `HAVING` keeps.
compare_with_cpu "SELECT k, count(), sum(v) FROM gpu_in_order WHERE j != 0 AND j != 4 GROUP BY k"
compare_with_cpu "SELECT k FROM gpu_in_order GROUP BY k HAVING sum(v) > 100"
# Two keys, and the ranges of marks that the primary key leaves of a part.
compare_with_cpu "SELECT k, j, count(), sum(v) FROM gpu_in_order GROUP BY k, j"
compare_with_cpu "SELECT k, count(), max(v) FROM gpu_in_order WHERE k BETWEEN 100000 AND 1100000 GROUP BY k"
# A key that is not the first of the primary key, and parts that overlap.
check_in_order "SELECT j, sum(v) FROM gpu_in_order GROUP BY j" "not in order"
check_in_order "SELECT k, sum(v) FROM gpu_overlapping GROUP BY k" "not in order"
compare_with_cpu "SELECT k, count(), sum(v) FROM gpu_overlapping GROUP BY k"
