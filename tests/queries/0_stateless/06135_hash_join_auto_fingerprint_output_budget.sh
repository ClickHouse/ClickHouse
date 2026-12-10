#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

config=$(mktemp "$CLICKHOUSE_TMP/output-budget.XXXXXX")
trap 'rm -f "$config"' EXIT
cat > "$config" <<'XML'
<clickhouse><query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>600000</flush_interval_milliseconds></query_log></clickhouse>
XML

# Start a fresh local pipeline for every observation. The client formats its result in
# the query's thread group. Even the single aggregate row goes through parallel TSV.
measure()
{
    local mode=$1 limit=$2 output
    output=$($CLICKHOUSE_LOCAL --config-file "$config" --multiquery --query "
        SET join_algorithm='hash', hash_join_layout='serial', max_threads=1, max_insert_threads=1,
            max_block_size=65536, preferred_block_size_bytes=0, max_untracked_memory=1,
            min_joined_block_size_rows=0, min_joined_block_size_bytes=0, min_insert_block_size_rows=0, min_insert_block_size_bytes=0,
            enable_hash_join_row_store=0, use_query_cache=0, query_plan_join_swap_table=0, query_plan_optimize_join_order_limit=1,
            query_plan_optimize_join_order_randomize=0, query_plan_convert_join_to_in=0,
            query_plan_join_shard_by_pk_ranges=0, query_plan_read_in_order_through_join=0,
            enable_join_runtime_filters=0, enable_join_fixed_hash_table_conversion=0,
            max_bytes_before_external_join=0, max_bytes_ratio_before_external_join=0,
            output_format_parallel_formatting=1, log_queries=1, log_profile_events=1;
        CREATE TABLE b (k UInt64, v UInt64) ENGINE=Memory;
        CREATE TABLE p (k UInt64) ENGINE=Memory;
        INSERT INTO b SELECT intHash64(number), number FROM numbers(65536);
        INSERT INTO p SELECT intHash64(if(number % 64 = 0, number % 65536, 65536 + number)) FROM numbers(4096);
        INSERT INTO p SELECT intHash64(if(number % 64 = 0, number % 65536, 65536 + number)) FROM numbers(4096, 2093056);
        SELECT count(), sum(b.v) FROM p ALL LEFT JOIN b USING (k)
            SETTINGS max_block_size=4096, experimental_join_fingerprint_mode=$mode, max_memory_usage=$limit, log_comment='output-budget' FORMAT TSV;
        SYSTEM FLUSH LOGS query_log;
        SELECT memory_usage, ProfileEvents['HashJoinFingerprintBytes'] FROM system.query_log
            WHERE current_database = currentDatabase() AND type='QueryFinish' AND log_comment='output-budget' FORMAT TSV;
    ") || return 1
    local expected=$'2097152\t1072693248\n'
    local metrics=${output#"$expected"}
    local pair=$'^[0-9]+\t[0-9]+$'
    if [[ $metrics == "$output" || ! $metrics =~ $pair ]]; then
        echo "Expected the join result and one QueryFinish metric row, got: $output" >&2
        return 1
    fi
    echo "$metrics"
}

# Allow for build-dependent allocation sizes. The reported failure used 7,600,000
# bytes. The ordinary controls must complete under the same limit as automatic lookup.
ordinary=$(measure 0 0)
read -r peak _ <<< "$ordinary"
limit=$((peak + 131072))
(( limit >= 7600000 )) || limit=7600000
measure 0 "$limit" >/dev/null
tight=$(measure 4 "$limit")
ample=$(measure 4 "$((limit + 32 * 1024 * 1024))")
read -r _ tight_bytes <<< "$tight"
read -r _ ample_bytes <<< "$ample"
[[ $tight_bytes == 0 ]]
case $(uname -m) in
    aarch64|arm64) (( ample_bytes > 0 )) ;;
esac
echo 'The cold result fits and automatic lookup can still build with headroom.'
