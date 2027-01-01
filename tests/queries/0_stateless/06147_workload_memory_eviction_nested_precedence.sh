#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: the MEMORY RESERVATION resource is system-global, so it is shared with every other workload test.

# Memory reservation eviction across a nested precedence hierarchy, as specified in
# docs/concepts/features/configuration/server-config/workload-scheduling.mdx:
# "When memory needs to be freed, workloads with lower precedence and higher normalized memory
# usage are evicted first" and "Pending allocation of lower precedence never kills workload of
# higher precedence".
# The eviction decision is taken at the least common ancestor of the killer and the victim
# (workload `w`), and is then propagated down through the nested precedence node of the victim
# subtree (workload `lo`), which must not re-apply the precedence rules of its own children.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

u=$CLICKHOUSE_TEST_UNIQUE_NAME
victim_id=victim_$u
files=$CLICKHOUSE_TMP/$u
mkdir -p "$files"

resource=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.resources WHERE unit = 'MemoryByte' LIMIT 1")
created_resource=
victim_pid=

function cleanup()
{
    if [[ -n $victim_pid ]]; then
        kill "$victim_pid" 2>/dev/null || :
        wait "$victim_pid" 2>/dev/null || :
    fi
    $CLICKHOUSE_CLIENT -nm -q "
        DROP WORKLOAD IF EXISTS lolo_$u;
        DROP WORKLOAD IF EXISTS lohi_$u;
        DROP WORKLOAD IF EXISTS lo_$u;
        DROP WORKLOAD IF EXISTS hi_$u;
        DROP WORKLOAD IF EXISTS w_$u;
    " >/dev/null 2>&1 || :
    if [[ -n $created_resource ]]; then
        $CLICKHOUSE_CLIENT -q "DROP RESOURCE $resource" >/dev/null 2>&1 || :
    fi
    rm -rf "$files"
}
trap cleanup EXIT

if [[ -z $resource ]]; then
    resource=memory_$u
    if $CLICKHOUSE_CLIENT -q "CREATE RESOURCE $resource (MEMORY RESERVATION)" 2>/dev/null; then
        created_resource=1
    else # Another test created the single system-global memory reservation resource meanwhile
        resource=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.resources WHERE unit = 'MemoryByte' LIMIT 1")
    fi
fi

# w (max_memory = 20Mi)
# |- hi   (precedence 0) -- the killer runs here
# `- lo   (precedence 1)
#    |- lohi (precedence 0) -- makes `lo` a precedence node, stays idle
#    `- lolo (precedence 1) -- the victim runs here
$CLICKHOUSE_CLIENT -nm -q "
    CREATE WORKLOAD w_$u SETTINGS max_memory = '20Mi';
    CREATE WORKLOAD hi_$u IN w_$u SETTINGS precedence = 0;
    CREATE WORKLOAD lo_$u IN w_$u SETTINGS precedence = 1;
    CREATE WORKLOAD lohi_$u IN lo_$u SETTINGS precedence = 0;
    CREATE WORKLOAD lolo_$u IN lo_$u SETTINGS precedence = 1;
"

# Two nested precedence nodes: one in `w` (the least common ancestor) and one in `lo`.
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM system.scheduler
    WHERE type = 'precedence_allocation' AND path LIKE '%/w_$u/%'
"

# The victim holds 16Mi of the 20Mi limit. `sleepEachRow` with `max_block_size = 1` ticks the
# pipeline once per row, so the eviction is delivered between processor executions.
# The row count is large enough that the query cannot finish on its own inside the `timeout`
# below: the reservation is therefore still held whenever the killer asks for memory, however
# long the client start and the admission poll take. Only two endings are possible: the eviction
# that is asserted below, or the `timeout`, which fails the test loudly instead of printing a
# plausible-looking result.
timeout --kill-after=5 30 $CLICKHOUSE_CLIENT --query_id "$victim_id" --workload "lolo_$u" \
    --reserve_memory 16Mi --max_block_size 1 --max_threads 1 \
    -q "SELECT sleepEachRow(0.1) FROM numbers(100000) FORMAT Null" > "$files/victim.log" 2>&1 &
victim_pid=$!

# Presence in system.processes means the reservation was already admitted: ProcessList::insert
# constructs the reservation before publishing the query, and only then is the eviction correct.
# Every poll is a round trip to the server, so the loop needs no extra delay.
deadline=$((SECONDS + 20))
until [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$victim_id'") == 1 ]]; do
    if (( SECONDS >= deadline )) || ! kill -0 "$victim_pid" 2>/dev/null; then
        echo "Timed out waiting for the memory reservation of the victim" >&2
        cat "$files/victim.log" >&2
        exit 1
    fi
done

# The killer needs 16Mi more than the limit allows, so the lower precedence subtree is evicted.
# The victim is still running here by construction, so this call can only return after the
# eviction; without it the killer waits for memory and the `timeout` fails the test.
timeout --kill-after=5 30 $CLICKHOUSE_CLIENT --workload "hi_$u" --reserve_memory 16Mi \
    --max_block_size 1 --max_threads 1 -q "SELECT count() FROM numbers(1)"

wait "$victim_pid" || :
victim_pid=
grep -o -m1 'RESOURCE_LIMIT_EXCEEDED' "$files/victim.log" || echo 'VICTIM_WAS_NOT_EVICTED'
