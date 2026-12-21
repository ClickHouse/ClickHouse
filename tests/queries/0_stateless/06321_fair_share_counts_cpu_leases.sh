#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: the MASTER THREAD and WORKER THREAD resources are server-global, and the fair share of CPU slots
# counts the queries of the whole server

# An automatic `max_threads` is lowered to the fair share of CPU slots: the slot limit divided between the running
# queries and the new one. With a CPU resource of the workload scheduler the running queries hold CPU leases, which
# count if they have more than one thread and belong to the same workload as the new query. The slot limit is twice
# the number of cores (`programs/server/config.xml`) and the automatic `max_threads` is the number of cores, so a query
# planned next to three such queries gets a quarter of the limit, while one planned next to three one-thread queries,
# or next to three queries of another workload, is not lowered.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -nm -q "
    DROP WORKLOAD IF EXISTS 06321_wl;
    DROP WORKLOAD IF EXISTS 06321_other;
    DROP RESOURCE IF EXISTS 06321_cpu;
    CREATE RESOURCE 06321_cpu (MASTER THREAD, WORKER THREAD);
    CREATE WORKLOAD 06321_wl;
    CREATE WORKLOAD 06321_other;
"

# Runs three queries with `max_threads = $1` in the workload `$2`, then prints whether the width of a query of the
# workload `06321_wl` planned next to them is `$3`: `narrowed` (between a sixth and a quarter of the slot limit) or
# `not_narrowed` (above a quarter of the slot limit).
function check()
{
    local threads=$1 workload=$2 expected=$3
    local prefix="${CLICKHOUSE_DATABASE}_${threads}_${workload}"

    for i in 1 2 3; do
        $CLICKHOUSE_CLIENT --query_id="${prefix}_$i" --workload="$workload" --max_threads="$threads" \
            --use_concurrency_control=1 --max_threads_min_free_memory_per_thread=0 \
            --max_execution_time=120 --timeout_overflow_mode=break --max_rows_to_read=0 \
            -q "SELECT count() FROM numbers_mt(1000000000000) WHERE NOT ignore(sipHash64(number)) FORMAT Null" >/dev/null 2>&1 &
    done

    local running=0
    for _ in {1..600}; do
        running=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE startsWith(query_id, '${prefix}_') AND read_rows > 0")
        [[ "$running" == 3 ]] && break
        sleep 0.1
    done

    local slots explain line width
    slots=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.metrics WHERE metric = 'ConcurrencyControlSoftLimit'")
    explain=$($CLICKHOUSE_CLIENT --workload=06321_wl -q "
        EXPLAIN PIPELINE SELECT sum(sipHash64(number)) FROM numbers_mt(1000000000)
        SETTINGS max_threads = 0, use_concurrency_control = 1, use_concurrency_control_for_max_threads = 1,
            max_threads_min_free_memory_per_thread = 0")

    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE startsWith(query_id, '${prefix}_') SYNC FORMAT Null"
    wait

    line=$(grep -m1 'AggregatingTransform' <<< "$explain")
    if [[ -z "$line" ]]; then
        echo "0 no AggregatingTransform"
        return
    fi
    if [[ "$line" == *×* ]]; then
        width=$(grep -o '× [0-9]*' <<< "$line" | grep -o '[0-9]*$')
    else
        width=1
    fi

    local quarter=$(( slots / 4 > 1 ? slots / 4 : 1 ))
    local lower=$(( slots / 6 > 1 ? slots / 6 : 1 ))
    local ok=0
    if [[ "$running" == 3 && "$slots" -gt 0 ]]; then
        if [[ "$expected" == narrowed ]]; then
            (( lower <= width && width <= quarter )) && ok=1
        else
            (( width > quarter )) && ok=1
        fi
    fi
    if [[ "$ok" == 1 ]]; then
        echo 1
    else
        echo "0 running=$running slots=$slots width=$width expected=$expected"
    fi
}

check 2 06321_wl narrowed
check 1 06321_wl not_narrowed
check 2 06321_other not_narrowed

$CLICKHOUSE_CLIENT -nm -q "
    DROP WORKLOAD 06321_wl;
    DROP WORKLOAD 06321_other;
    DROP RESOURCE 06321_cpu;
"
