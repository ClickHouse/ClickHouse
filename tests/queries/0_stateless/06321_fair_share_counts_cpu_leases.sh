#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: the MASTER THREAD and WORKER THREAD resources are server-global, and the fair share of CPU slots
# counts the queries of the whole server

# An automatic `max_threads` is lowered to the fair share of CPU slots: the slot limit divided between the running
# queries and the new one. With a CPU resource of the workload scheduler the running queries hold CPU leases, which
# count if they have more than one thread. The slot limit is twice the number of cores (`programs/server/config.xml`)
# and the automatic `max_threads` is the number of cores, so a query planned next to three such queries gets at most
# a quarter of the limit, while one planned next to three one-thread queries is not lowered.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -nm -q "
    DROP WORKLOAD IF EXISTS 06321_wl;
    DROP RESOURCE IF EXISTS 06321_cpu;
    CREATE RESOURCE 06321_cpu (MASTER THREAD, WORKER THREAD);
    CREATE WORKLOAD 06321_wl;
"

# Runs three queries with `max_threads = $1` in the workload, then prints whether the width of a query planned next to
# them satisfies `$2` (`<=` or `>`) against a quarter of the slot limit.
function check()
{
    local threads=$1 op=$2
    local prefix="${CLICKHOUSE_DATABASE}_${threads}"

    for i in 1 2 3; do
        $CLICKHOUSE_CLIENT --query_id="${prefix}_$i" --workload=06321_wl --max_threads="$threads" \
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

    local slots width
    slots=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.metrics WHERE metric = 'ConcurrencyControlSoftLimit'")
    width=$($CLICKHOUSE_CLIENT -q "
        EXPLAIN PIPELINE SELECT sum(sipHash64(number)) FROM numbers_mt(1000000000)
        SETTINGS max_threads = 0, use_concurrency_control = 1, use_concurrency_control_for_max_threads = 1,
            max_threads_min_free_memory_per_thread = 0" | grep -o 'AggregatingTransform × [0-9]*' | grep -o '[0-9]*$')
    width=${width:-1}

    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE startsWith(query_id, '${prefix}_') SYNC FORMAT Null"
    wait

    local quarter=$(( slots / 4 > 1 ? slots / 4 : 1 ))
    if [[ "$running" == 3 && "$slots" -gt 0 ]] && (( width $op quarter )); then
        echo 1
    else
        echo "0 running=$running slots=$slots width=$width"
    fi
}

check 2 '<='
check 1 '>'

$CLICKHOUSE_CLIENT -nm -q "
    DROP WORKLOAD 06321_wl;
    DROP RESOURCE 06321_cpu;
"
