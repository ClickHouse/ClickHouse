#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: The failpoint pauses cache writers across the server.
# Tag no-fasttest: Tests using server-wide failpoints must run in isolation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

prefix="qrc_${CLICKHOUSE_DATABASE}_${BASHPID}"
query="SELECT sum(number) FROM numbers(1000) SETTINGS use_query_cache=1, query_cache_min_query_runs=0, query_cache_min_query_duration=0, query_cache_ttl=300"

wait_for_writer()
{
    timeout --kill-after=2s 30s $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT query_result_cache_before_buffer PAUSE"
}

wait_for_queries()
{
    local id=$1 event=$2 value=$3 expected=$4 count
    local deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
        count=$($CLICKHOUSE_CLIENT --query "
            SELECT count() FROM system.processes
            WHERE startsWith(query_id, '$id') AND ProfileEvents['$event'] >= $value")
        if (( count == expected )); then
            return
        fi
        sleep 0.1
    done
    echo "Expected $expected queries with prefix $id and $event >= $value, got $count" >&2
    return 1
}

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer; SYSTEM CLEAR QUERY CACHE"' EXIT
for mode in success takeover timeout; do
    batch="${prefix}_${mode}_"
    $CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE; SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
    $CLICKHOUSE_CLIENT --query_id "${batch}owner" --query "$query, query_cache_herd_wait_timeout=300" >"${CLICKHOUSE_TMP}/${batch}owner" 2>"${CLICKHOUSE_TMP}/${batch}err" &
    owner=$!
    wait_for_writer

    pids=()
    for i in 1 2 3 4; do
        # In the timeout case two callers opt out and two exhaust a short deadline.
        limit=300
        if [[ $mode == timeout ]]; then
            limit=$((i % 2))
        fi
        $CLICKHOUSE_CLIENT --query_id "${batch}other_$i" --query "$query, query_cache_herd_wait_timeout=$limit" >"${CLICKHOUSE_TMP}/${batch}$i" &
        pids+=("$!")
    done

    if [[ $mode == timeout ]]; then
        # All four have started executing while the first writer is still paused.
        wait_for_queries "${batch}other_" QueryCacheMisses 1 4
    else
        wait_for_queries "${batch}other_" QueryCacheWaits 1 4
        if [[ $mode == takeover ]]; then
            # Release just the killed writer. Exactly one waiter should take over.
            $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '${batch}owner' ASYNC FORMAT Null"
            $CLICKHOUSE_CLIENT --query "SYSTEM NOTIFY FAILPOINT query_result_cache_before_buffer"
            if wait "$owner" || ! grep -qF QUERY_WAS_CANCELLED "${CLICKHOUSE_TMP}/${batch}err"; then
                cat "${CLICKHOUSE_TMP}/${batch}err" >&2
                exit 1
            fi
            wait_for_writer
            wait_for_queries "${batch}other_" QueryCacheWaits 2 3
        else
            # Clearing the cache must keep existing waiters attached to the writer.
            $CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE"
        fi
    fi

    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
    if [[ $mode != takeover ]]; then
        wait "$owner"
        cat "${CLICKHOUSE_TMP}/${batch}owner"
    fi
    for i in 1 2 3 4; do
        wait "${pids[i-1]}"
        cat "${CLICKHOUSE_TMP}/${batch}$i"
    done

    # Each finished query records exactly one cache outcome, including after a second lookup.
    expected=5
    if [[ $mode == takeover ]]; then
        expected=4
    fi
    deadline=$((SECONDS + 30))
    while clickhouse_test_time_left; do
        counts=$($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS query_log;
            SELECT '$mode',
                countIf(query_cache_usage = 'Write' AND ProfileEvents['QueryCacheMisses'] = 1 AND ProfileEvents['QueryCacheHits'] = 0),
                countIf(query_cache_usage = 'Read' AND ProfileEvents['QueryCacheHits'] = 1 AND ProfileEvents['QueryCacheMisses'] = 0),
                countIf(ProfileEvents['QueryCacheWaits'] > 0)
            FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600
              AND type = 'QueryFinish' AND current_database = currentDatabase() AND startsWith(query_id, '$batch')
            HAVING count() = $expected")
        if [[ -n $counts ]]; then
            echo "$counts"
            break
        fi
        if (( SECONDS >= deadline )); then
            echo "Missing finished queries for $batch" >&2
            exit 1
        fi
        sleep 0.1
    done
done
