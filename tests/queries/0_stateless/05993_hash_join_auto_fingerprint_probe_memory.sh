#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

settings=(
    --join_algorithm=hash --hash_join_layout=serial --max_threads=1
    --max_insert_threads=1 --max_block_size=65536 --preferred_block_size_bytes=0
    --max_untracked_memory=1 --use_query_cache=0 --use_query_condition_cache=0
    --enable_parallel_replicas=0 --serialize_query_plan=0 --enable_join_runtime_filters=0
    --query_plan_join_swap_table=0 --query_plan_optimize_join_order_limit=1
    --query_plan_optimize_join_order_randomize=0 --query_plan_convert_join_to_in=0
    --query_plan_join_shard_by_pk_ranges=0 --query_plan_read_in_order_through_join=0
    --enable_join_fixed_hash_table_conversion=0 --enable_hash_join_row_store=0
    --max_bytes_before_external_join=0 --max_bytes_ratio_before_external_join=0
    --max_rows_in_join=0 --max_bytes_in_join=0 --join_use_nulls=0
    --log_queries=1 --log_queries_min_type=QUERY_FINISH --log_profile_events=1
    --log_queries_probability=1 --log_queries_min_query_duration_ms=0
)

query()
{
    $CLICKHOUSE_CLIENT "${settings[@]}" "$@"
}

trap 'query --multiquery --query "DROP TABLE IF EXISTS fp_memory_probe; DROP TABLE IF EXISTS fp_memory_build"' EXIT
query --multiquery --query "
    CREATE TABLE fp_memory_build (k UInt64, v UInt64) ENGINE = Memory;
    CREATE TABLE fp_memory_probe (k UInt64) ENGINE = Memory;
    INSERT INTO fp_memory_build SELECT intHash64(number), number FROM numbers(65536);
"

prefix=$(query --query 'SELECT generateUUIDv4()')
measure()
{
    local id="${prefix}-$1"
    local answer
    answer=$(query --query_id="$id" --experimental_join_fingerprint_mode="$2" --max_memory_usage="$3" --query "
        SELECT count(), sum(b.v) FROM fp_memory_probe AS p ALL LEFT JOIN fp_memory_build AS b USING (k)
        SETTINGS max_block_size = $probe_rows")
    [[ "$answer" == $'2097152\t1072693248' ]] || { echo "Unexpected join result: $answer" >&2; return 1; }
    query --query 'SYSTEM FLUSH LOGS query_log'
    query --param_id="$id" --query "
        SELECT memory_usage, ProfileEvents['HashJoinFingerprintBytes']
        FROM system.query_log WHERE current_database = currentDatabase() AND query_id = {id:String} AND type = 'QueryFinish'"
}

# Measure the ordinary peak on this server. Leave room for half the tag bytes, so the join
# can emit its payload with ordinary lookup and cannot keep the full index at the same peak.
for shape in '65536 65536' '4096 65536' '4096 4096'; do
    read -r first_block probe_rows <<< "$shape"
    # Keep the rows and their order identical. Separate inserts preserve the first block boundary in `Memory`.
    remaining=$((2097152 - first_block))
    key='intHash64(if(number % 64 = 0, number % 65536, 65536 + number))'
    query --multiquery --query "
        TRUNCATE TABLE fp_memory_probe;
        INSERT INTO fp_memory_probe SELECT $key FROM numbers($first_block);
        INSERT INTO fp_memory_probe SELECT $key FROM numbers($first_block, $remaining);
    "
    ordinary=$(measure "$first_block-$probe_rows-ordinary" 0 0)
    repeat=$(measure "$first_block-$probe_rows-repeat" 0 0)
    forced=$(measure "$first_block-$probe_rows-forced" 2 0)
    read -r peak _ <<< "$ordinary"
    read -r repeat_peak _ <<< "$repeat"
    read -r _ index <<< "$forced"
    (( index > 0 ))
    limit=$(( (peak > repeat_peak ? peak : repeat_peak) + index / 2 ))
    for mode in 0 2 4; do
        row=$(measure "$first_block-$probe_rows-tight-$mode" "$mode" "$limit")
        read -r _ allocated <<< "$row"
        # A smaller configured probe size lets a retained index fit by resuming the larger stored blocks in pieces.
        if (( probe_rows == 65536 )); then
            [[ "$allocated" == 0 ]]
        fi
    done
done
echo 'The join emitted every row within the ordinary probe budget.'
