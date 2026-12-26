#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-fasttest: needs the S3 test disk.
# no-parallel: the pauseable failpoints hold every matching S3 prefetch on the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

table=t_s3_prefetch_cancellation
id="$CLICKHOUSE_TEST_UNIQUE_NAME"
out="$CLICKHOUSE_TMP/$id.out"
fp=
inject=s3_prefetch_throw_expired_token
query() { $CLICKHOUSE_CLIENT "$@"; }
cleanup()
{
    if [[ -n "$fp" ]]; then query -q "SYSTEM DISABLE FAILPOINT $fp"; fi
    query -q "SYSTEM DISABLE FAILPOINT $inject; DROP TABLE IF EXISTS $table SYNC"
}
trap cleanup EXIT

query -q "CREATE TABLE $table (id UInt64, a UInt64, b UInt64, c UInt64, INDEX idx a TYPE minmax GRANULARITY 1)
    ENGINE=MergeTree ORDER BY id SETTINGS storage_policy='s3_no_cache', index_granularity=512,
    min_rows_for_wide_part=0, min_bytes_for_wide_part=0, prewarm_mark_cache=0;
    INSERT INTO $table SELECT number, number+1, number+2, number+3 FROM numbers(8192)"

settings=(--max_threads 1 --enable_parallel_replicas 0 --optimize_move_to_prewhere 0
    --use_query_cache 0 --use_query_condition_cache 0 --use_columns_cache 0
    --enable_filesystem_cache 0 --use_uncompressed_cache 0 --use_page_cache_for_disks_without_file_cache 0
    --remote_filesystem_read_method threadpool --remote_filesystem_read_prefetch 1
    --filesystem_prefetches_limit 4 --filesystem_prefetch_max_memory_usage 1073741824 --log_queries 1)
read_query="SELECT sum(a+b+c) FROM $table WHERE id >= 2048"
gets="ProfileEvents['S3GetObject']"
errors="ProfileEvents['ReadBufferFromS3RequestsErrors']"
logged()
{
    query -q "SELECT $1 FROM system.query_log WHERE current_database = currentDatabase() AND query_id='$2' AND type != 'QueryStart'"
}

query "${settings[@]}" --allow_prefetched_read_pool_for_remote_filesystem 1 --load_marks_asynchronously 0 \
    --query_id "${id}_control" -q "$read_query FORMAT Null"
query -q "SYSTEM FLUSH LOGS query_log"
control=$(logged "$gets" "${id}_control")

for stage in timeout marks replace remote refiner retry; do
    query_id="${id}_$stage"
    pool=1
    async_marks=0
    expected=QUERY_WAS_CANCELLED
    stage_query="$read_query"
    skip_indexes=0
    extra=()
    fp=s3_prefetch_before_get_object
    query -q "SYSTEM DROP MARK CACHE"
    case "$stage" in
        timeout)
            fp=s3_prefetch_after_successful_get
            expected=TIMEOUT_EXCEEDED
            extra+=(--max_execution_time 3 --timeout_overflow_mode throw)
            ;;
        marks)
            pool=0
            async_marks=1
            fp=s3_marks_before_async_load
            ;;
        replace)
            # Cold marks are read synchronously while preparing the prefetch.
            pool=0
            ;;
        remote)
            pool=0
            query "${settings[@]}" --load_marks_asynchronously 0 --allow_prefetched_read_pool_for_remote_filesystem 0 -q "$read_query FORMAT Null"
            ;;
        refiner)
            fp=prefetch_refiner_after_refine
            async_marks=1
            stage_query="SELECT sum(a) FROM $table WHERE a < 4096"
            skip_indexes=1
            extra+=(--max_rows_to_read 0 --max_rows_to_read_leaf 0 --max_partitions_to_read 0 --use_skip_indexes_on_data_read 1 --use_indexes_refiner_in_read_pools 1)
            ;;
        retry)
            fp=s3_prefetch_before_retry
            query -q "SYSTEM ENABLE FAILPOINT $inject"
            ;;
    esac

    query -q "SYSTEM ENABLE FAILPOINT $fp"
    query "${settings[@]}" "${extra[@]}" --allow_prefetched_read_pool_for_remote_filesystem "$pool" \
        --use_skip_indexes "$skip_indexes" --load_marks_asynchronously "$async_marks" --query_id "$query_id" -q "$stage_query" >"$out" 2>&1 &
    pid=$!
    timeout 45 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $fp PAUSE"

    if [[ "$stage" == replace ]]; then
        # A replacement sets the query's killed flag without going through `KILL QUERY`.
        query --query_id "$query_id" --replace_running_query 1 --replace_running_query_max_wait_ms 1 \
            -q "SELECT 1" >"$out.replace" 2>&1 && exit 1
        grep -Fq 'QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING' "$out.replace"
    elif [[ "$stage" != timeout ]]; then
        query -q "KILL QUERY WHERE query_id='$query_id' ASYNC FORMAT Null"
    fi
    for _ in {1..300}; do
        cancelled=$(query -q "SELECT is_cancelled FROM system.processes WHERE query_id='$query_id'")
        [[ "$cancelled" == 1 ]] && break
        sleep 0.1
    done
    [[ "$cancelled" == 1 ]]
    read -r before remote_prefetches <<< "$(query -q "SELECT $gets, ProfileEvents['RemoteFSPrefetches'] FROM system.processes WHERE query_id='$query_id'")"
    query -q "SYSTEM DISABLE FAILPOINT $fp"
    fp=
    if wait "$pid" || ! grep -Fq "$expected" "$out"; then cat "$out"; exit 1; fi
    if [[ "$stage" == retry ]]; then query -q "SYSTEM DISABLE FAILPOINT $inject"; fi
    query -q "SYSTEM FLUSH LOGS query_log, text_log"
    read -r after failures <<< "$(logged "$gets, $errors" "$query_id")"
    if [[ "$stage" == timeout ]]; then
        grep -Fq 'Timeout exceeded: elapsed' "$out"
        quiet=$(query -q "SELECT count() > 0 AND countIf(logger_name='ReadBuffer' AND
            startsWith(message, 'ReadBuffer is canceled by the exception')) = 0
            FROM system.text_log WHERE event_time >= now() - INTERVAL 10 MINUTE AND query_id='$query_id' AND level='Debug'")
        [[ "$quiet" == 1 ]]
    fi
    case "$stage" in
        timeout) (( before >= 1 && before + 1 < control && after >= before && after <= before + 1 && failures == 0 )) ;;
        retry) (( before == 1 && after == 1 && failures == 1 )) ;;
        refiner) (( after == before && failures == 0 )) ;;
        replace) (( before == 0 && after == 0 && failures == 0 && remote_prefetches == 0 )) ;;
        remote) (( before == 0 && after == 0 && failures == 0 && remote_prefetches > 0 )) ;;
        marks) (( before == 0 && after == 0 && failures == 0 )) ;;
    esac || {
        echo "$stage: before=$before after=$after control=$control failures=$failures remote_prefetches=$remote_prefetches" >&2
        exit 1
    }
    echo "$stage OK"
done
