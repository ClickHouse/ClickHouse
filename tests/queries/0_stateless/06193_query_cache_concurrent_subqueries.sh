#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: The failpoint pauses cache writers across the server.
# Tag no-fasttest: Tests using server-wide failpoints must run in isolation.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

prefix="subquery_cache_${CLICKHOUSE_DATABASE}_${BASHPID}"
settings="enable_analyzer=1, parallel_replicas_plan_based=0, query_cache_min_query_runs=0, query_cache_min_query_duration=0,
    query_cache_ttl=300, query_cache_herd_wait_timeout=300, use_query_condition_cache=0, use_skip_indexes_on_data_read=0"
inner="SELECT sum(number) AS x FROM numbers(100000)"
trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer; SYSTEM CLEAR QUERY CACHE"' EXIT

wait_for_queries()
{
    local id=$1 event=$2 value=$3 expected=$4 count deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
        count=$($CLICKHOUSE_CLIENT --query "
            SELECT count() FROM system.processes
            WHERE startsWith(query_id, '$id') AND ProfileEvents['$event'] = $value")
        if (( count == expected )); then
            return
        fi
        sleep 0.1
    done
    echo "Expected $expected queries with prefix $id and $event = $value, got $count" >&2
    return 1
}

for mode in propagated union takeover scalar; do
    batch="${prefix}_${mode}_"
    outer_settings="$settings"
    case "$mode" in
        propagated)
            subquery="$inner"
            outer_settings+=", use_query_cache=1, query_cache_for_subqueries=1"
            ;;
        union)
            subquery="$inner UNION ALL SELECT toUInt64(1) AS x FROM numbers(1) SETTINGS use_query_cache=1"
            ;;
        takeover|scalar)
            subquery="$inner SETTINGS use_query_cache=1"
            ;;
    esac

    # Only the subquery is common to the three requests.
    if [[ $mode == scalar ]]; then
        query="($subquery) SETTINGS $outer_settings"
    else
        query="sum(x) FROM ($subquery) SETTINGS $outer_settings"
    fi
    $CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE; SYSTEM ENABLE FAILPOINT query_result_cache_before_buffer"
    $CLICKHOUSE_CLIENT --query_id "${batch}owner" --query "SELECT 0, $query" >/dev/null 2>"${CLICKHOUSE_TMP}/${batch}err" &
    owner=$!
    timeout --kill-after=2s 30s $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT query_result_cache_before_buffer PAUSE"
    pids=()
    for i in 1 2; do
        $CLICKHOUSE_CLIENT --query_id "${batch}waiter_$i" --query "SELECT $i, $query" >"${CLICKHOUSE_TMP}/${batch}$i" &
        pids+=("$!")
    done
    wait_for_queries "${batch}waiter_" QueryCacheWaits 1 2

    if [[ $mode == propagated ]]; then
        # This query owns a different subquery enclosing the busy one. It must reach all
        # three misses without waiting, even while the first writer is still paused.
        $CLICKHOUSE_CLIENT --query_id "${batch}nested" --query "
            SELECT sum(y) FROM (SELECT x + 1 AS y FROM ($inner)) SETTINGS $outer_settings" >"${CLICKHOUSE_TMP}/${batch}nested" &
        nested_pid=$!
        wait_for_queries "${batch}nested" QueryCacheMisses 3 1
    elif [[ $mode == takeover ]]; then
        # Inspecting a plan must finish while the writer is still paused.
        timeout --kill-after=2s 30s $CLICKHOUSE_CLIENT --query "EXPLAIN SELECT 3, $query; DESCRIBE (SELECT 3, $query)" >/dev/null
        $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '${batch}owner' ASYNC FORMAT Null"
    fi
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT query_result_cache_before_buffer"
    if [[ $mode == takeover ]]; then
        if wait "$owner" || ! grep -qF QUERY_WAS_CANCELLED "${CLICKHOUSE_TMP}/${batch}err"; then
            cat "${CLICKHOUSE_TMP}/${batch}err" >&2
            exit 1
        fi
    else
        wait "$owner"
    fi
    if [[ $mode == propagated ]]; then
        wait "$nested_pid"
        cat "${CLICKHOUSE_TMP}/${batch}nested"
    fi
    for i in 1 2; do
        wait "${pids[i-1]}"
        cat "${CLICKHOUSE_TMP}/${batch}$i"
    done

    # Propagation adds a top-level miss per waiter. After cancellation one waiter must scan the data.
    deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
        counts=$($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS query_log;
            SELECT '$mode', countIf(read_rows >= 100000), sum(ProfileEvents['QueryCacheHits']), sum(ProfileEvents['QueryCacheMisses'])
            FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
              AND type = 'QueryFinish' AND startsWith(query_id, '${batch}waiter_')
            HAVING count() = 2")
        if [[ -n $counts ]]; then
            break
        fi
        sleep 0.1
    done
    echo "$counts"
done

# The second occurrence must not wait for the first one in the same plan.
$CLICKHOUSE_CLIENT --query "SYSTEM CLEAR QUERY CACHE"
timeout --kill-after=2s 30s $CLICKHOUSE_CLIENT --query "
    SELECT a.x, b.x FROM ($inner SETTINGS use_query_cache=1) AS a
    CROSS JOIN ($inner SETTINGS use_query_cache=1) AS b SETTINGS $settings"
