#!/usr/bin/env bash
# Tags: no-parallel
# - no-parallel: the `QUERY` resource is server-wide

# Two queries replace the same running query. The one that is registered first waits for a query slot, and the other
# replaces it in turn: the wait must end, and `KILL QUERY` must end the wait of the last one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

prefix="${CLICKHOUSE_DATABASE}"
wl="${prefix}_wl"

function http_query()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$1"
}

function cleanup()
{
    http_query "KILL QUERY WHERE startsWith(query_id, '${prefix}_') SYNC FORMAT Null" > /dev/null
    http_query "DROP WORKLOAD IF EXISTS ${wl}"
    http_query "DROP RESOURCE IF EXISTS ${prefix}_query"
}
trap cleanup EXIT

function wait_for_count()
{
    for _ in {1..600}
    do
        [[ $(http_query "SELECT count() FROM system.processes WHERE $1") == "$2" ]] && return
        sleep 0.05
    done
    echo "Timeout: $1"
}

http_query "CREATE RESOURCE ${prefix}_query (QUERY)"
http_query "CREATE WORKLOAD ${wl} SETTINGS max_concurrent_queries = 1"

no_limits="max_rows_to_read = 0, max_bytes_to_read = 0, max_execution_time = 0"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${prefix}_holder" \
    -d "SELECT count() FROM system.numbers SETTINGS workload = '${wl}', ${no_limits}" > /dev/null 2>&1 &
wait_for_count "query_id = '${prefix}_holder' AND read_rows > 0" 1

for i in {1..3}
do
    # The replaced query does not stop at once, so both queries that replace it wait for that
    id="${prefix}_replaced_${i}"
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${id}" \
        -d "SELECT sleep(1)" > /dev/null 2>&1 &
    wait_for_count "query_id = '${id}' AND read_rows > 0" 1

    pids=()
    for j in 1 2
    do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${id}&replace_running_query=1&replace_running_query_max_wait_ms=20000" \
            -d "SELECT ${j} SETTINGS workload = '${wl}'" > "${CLICKHOUSE_TMP}/replacing_${j}.out" 2>&1 &
        pids+=($!)
    done

    # One of the two is replaced by the other. Kill the one that is left
    for _ in {1..600}
    do
        [[ $(cat "${CLICKHOUSE_TMP}"/replacing_{1,2}.out | grep -c 'QUERY_WAS_CANCELLED') == 1 ]] && break
        sleep 0.05
    done
    wait_for_count "query_id = '${id}' AND admission_state = 'WaitingForQuerySlot' AND NOT is_cancelled" 1
    http_query "KILL QUERY WHERE query_id = '${id}' SYNC FORMAT Null"
    wait "${pids[@]}"
    cat "${CLICKHOUSE_TMP}"/replacing_{1,2}.out | grep -o -E '\([A-Z_]{8,}\)'
done
