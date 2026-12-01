#!/usr/bin/env bash

# Checks that a `GROUP BY` of integer keys on the device, which goes into one hash table of the keys (`CucoGroupBy`),
# returns what the CPU returns: with more groups than the table starts with, so that it grows while the batches come,
# with keys that have the bits of an empty slot, with several keys packed into one, and with a filter.
#
# Where the build has no GPU support, or the machine no usable device, both sides of every comparison run on the CPU,
# as in `05176_gpu_aggregation_group_by_sum`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Integers only, so that every result is exact on both paths whatever order the rows are added in.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE gpu_hash_table (k_i32 Int32, k_u64 UInt64, k_u16 UInt16, k_u8 UInt8, v_i64 Int64, v_u32 UInt32, v_u8 UInt8)
    ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0;

    -- 1.5M groups of \`k_i32\`, past the 0.5M keys the table starts with, and -1, the bits of its empty slot, in a seventh of
    -- the rows; the largest \`UInt64\`, the same for \`k_u64\`.
    INSERT INTO gpu_hash_table
    SELECT if(number % 7 = 0, -1, toInt32(number % 1500000) - 750000),
           if(number % 5 = 0, 18446744073709551615, intHash64(number % 1000000)),
           number % 3000, number % 200,
           toInt64(number) - 2000000, number % 100000, number % 256
    FROM numbers(3000000);
"

GPU_SETTINGS=()
if [ "$($CLICKHOUSE_CLIENT --query "SELECT value FROM system.build_options WHERE name = 'USE_GPU'")" == "1" ]; then
    PROBE_ERROR=$($CLICKHOUSE_CLIENT --allow_experimental_gpu_aggregation 1 \
        --query "SELECT sum(v_u32) FROM gpu_hash_table" 2>&1 > /dev/null)
    if [ -z "$PROBE_ERROR" ]; then
        GPU_SETTINGS=(--allow_experimental_gpu_aggregation 1 --allow_experimental_gpu_filtered_read 1)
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

# The table grows, and the key -1 is a group of its own.
compare_with_cpu "SELECT k_i32, count(), sum(v_i64), min(v_i64), max(v_u32), avg(v_u32) FROM gpu_hash_table GROUP BY k_i32"
# The same over batches of a few thousand rows, which the lanes add at once and keep aside while the table grows.
compare_with_cpu "SELECT k_i32, count(), sum(v_i64) FROM gpu_hash_table GROUP BY k_i32 SETTINGS gpu_aggregation_batch_bytes = 65536"
# Keys of 8 bytes, the largest of which has the bits of the empty slot.
compare_with_cpu "SELECT k_u64, count(), sum(v_u32), max(v_u8) FROM gpu_hash_table GROUP BY k_u64"
# Two keys packed into 8 bytes, and two into 4.
compare_with_cpu "SELECT k_i32, k_u16, count(), sum(v_i64) FROM gpu_hash_table GROUP BY k_i32, k_u16"
compare_with_cpu "SELECT k_u16, k_u8, count(), min(v_u32), avg(v_u8) FROM gpu_hash_table GROUP BY k_u16, k_u8"
# Few groups: the rows of a warp with one key are added by one of them.
compare_with_cpu "SELECT v_u8 % 3 AS k, count(), sum(v_i64), max(v_i64) FROM gpu_hash_table GROUP BY k"
# A filter, whose rows left out add nothing.
compare_with_cpu "SELECT k_i32, count(), sum(v_i64) FROM gpu_hash_table WHERE v_u32 < 50000 GROUP BY k_i32"
