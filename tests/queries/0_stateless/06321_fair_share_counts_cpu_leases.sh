#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: the MASTER THREAD and WORKER THREAD resources are server-global, and the fair share of CPU slots
# counts the queries of the whole server

# An automatic `max_threads` is lowered to the fair share of CPU slots: the slot limit divided between the running
# queries and the new one. With a CPU resource of the workload scheduler the running queries hold CPU leases, which
# count if they have more than one thread and belong to the same workload as the new query. The slot limit is twice
# the number of cores (`programs/server/config.xml`) and the automatic `max_threads` is the number of cores, so a query
# planned next to three such queries gets a quarter of the limit, while one planned next to three one-thread queries,
# or next to three queries of another workload, also when a subquery sets that other workload, is not lowered.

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

# Prints the pipeline width of a query of the workload `06321_wl`, or `none` if it has no `AggregatingTransform`.
# Variant `plain` reads `numbers_mt` directly, variant `nested` through a subquery that sets `workload = '06321_other'`.
function width_of()
{
    local variant=$1 source explain line
    if [[ "$variant" == nested ]]; then
        source="(SELECT number FROM numbers_mt(1000000000) SETTINGS workload = '06321_other')"
    else
        source="numbers_mt(1000000000)"
    fi
    explain=$($CLICKHOUSE_CLIENT --workload=06321_wl --max_rows_to_read=0 -q "
        EXPLAIN PIPELINE SELECT sum(sipHash64(number)) FROM $source
        SETTINGS max_threads = 0, use_concurrency_control = 1, use_concurrency_control_for_max_threads = 1,
            max_threads_min_free_memory_per_thread = 0")

    line=$(grep -m1 'AggregatingTransform' <<< "$explain")
    if [[ -z "$line" ]]; then
        echo none
    elif [[ "$line" == *×* ]]; then
        grep -o '× [0-9]*' <<< "$line" | grep -o '[0-9]*$'
    else
        echo 1
    fi
}

# Prints the largest width of `width_of $1` from at least three plans, and more until one is at least `$2` (at most 50),
# or `none`. The server's own background work (system log flushes) holds CPU slots for short times, which only lowers a
# width.
function max_width_of()
{
    local variant=$1 enough=$2 best=0 width i
    for i in {1..50}; do
        width=$(width_of "$variant")
        if [[ "$width" == none ]]; then
            echo none
            return
        fi
        (( width > best )) && best=$width
        (( i >= 3 && best >= enough )) && break
    done
    echo "$best"
}

# Runs three queries with `max_threads = $1` in the workload `$2`, then prints, for each variant of `width_of` in `$4`,
# whether a query of the workload `06321_wl` planned next to them is `$3`: `narrowed` (at most a quarter of the slot
# limit, and at least half of that) or `not_narrowed` (more than a quarter).
function check()
{
    local threads=$1 workload=$2 expected=$3 variants=$4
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

    local slots quarter variant enough
    local -A widths
    slots=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.metrics WHERE metric = 'ConcurrencyControlSoftLimit'")
    quarter=$(( slots / 4 ))
    if [[ "$expected" == narrowed ]]; then
        enough=$(( quarter / 2 ))
    else
        enough=$(( quarter + 1 ))
    fi
    for variant in $variants; do
        widths[$variant]=$(max_width_of "$variant" "$enough")
    done

    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE startsWith(query_id, '${prefix}_') SYNC FORMAT Null"
    wait

    local width ok
    for variant in $variants; do
        width=${widths[$variant]}
        if [[ "$width" == none ]]; then
            echo "0 no AggregatingTransform $variant"
            continue
        fi
        ok=0
        if [[ "$running" == 3 ]] && (( quarter >= 2 )); then
            if [[ "$expected" == narrowed ]]; then
                (( width >= quarter / 2 && width <= quarter )) && ok=1
            else
                (( width > quarter )) && ok=1
            fi
        fi
        if [[ "$ok" == 1 ]]; then
            echo 1
        else
            echo "0 $variant running=$running slots=$slots width=$width expected=$expected"
        fi
    done
}

check 2 06321_wl narrowed "plain nested"
check 1 06321_wl not_narrowed plain
check 2 06321_other not_narrowed "plain nested"

$CLICKHOUSE_CLIENT -nm -q "
    DROP WORKLOAD 06321_wl;
    DROP WORKLOAD 06321_other;
    DROP RESOURCE 06321_cpu;
"
