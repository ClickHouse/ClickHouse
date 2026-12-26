#!/usr/bin/env bash
# The memory side of the trade: what a warm pool costs while it sits idle, pipe against shared
# memory. Warms each function's pool with up to `--threads` query threads, then reads what the server's memory
# tracker charges, what the process has resident, and how much shared memory the system holds -
# the last one is where the regions' pages live (they are memfd pages, not part of the server's
# heap, and only the ones the server touched show in its RSS).
#
# Usage: ./idle_memory.sh [--clickhouse PATH] [--threads T]
set -euo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLICKHOUSE="${CLICKHOUSE:-$HERE/../../build/programs/clickhouse}"
THREADS=16

while [[ $# -gt 0 ]]; do
    case "$1" in
        --clickhouse) CLICKHOUSE="$2"; shift 2 ;;
        --threads)    THREADS="$2"; shift 2 ;;
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
done
command -v "$CLICKHOUSE" >/dev/null || { echo "clickhouse not found at $CLICKHOUSE (pass --clickhouse PATH)" >&2; exit 1; }

# shellcheck source=lib.sh
source "$HERE/lib.sh"
bench_start_server

metric() { # tracked / resident / pooled shared-memory bytes, and the system's Shmem, in MiB
    local tracked resident pooled shmem
    tracked="$(bench_client --query "SELECT value FROM system.metrics WHERE metric = 'MemoryTracking'")"
    pooled="$(bench_client --query "SELECT value FROM system.metrics WHERE metric = 'ExecutableUDFSharedMemoryPooledBytes'")"
    resident="$(awk '/^VmRSS:/ {print $2}' "/proc/$BENCH_SERVER_PID/status")"
    shmem="$(awk '/^Shmem:/ {print $2}' /proc/meminfo)"
    # The server reports bytes and procfs reports KiB. Keep large numbers out of Bash arithmetic.
    awk -v tracked="$tracked" -v resident="$resident" -v pooled="$pooled" -v shmem="$shmem" \
        'BEGIN { printf "%8.1f %8.1f %8.1f %8.1f\n", tracked/1048576, resident/1024, pooled/1048576, shmem/1024 }'
}

query_for() {
    # Give `numbers_mt` four full blocks per worker even at the configured pool size of 16.
    echo "SELECT sum(length($1(val))) FROM (SELECT leftPad(toString(number), 100, '0') AS val FROM numbers_mt(4194304)) SETTINGS max_threads = $THREADS, max_block_size = 65536"
}

worker_count() {
    # Both scripts run directly under the benchmark server, with no script arguments.
    ps -ww --ppid "$BENCH_SERVER_PID" -o args= | awk -F / -v script="$1" '
        $NF == script { ++workers }
        END {
            if (!workers) {
                print "No idle workers for " script > "/dev/stderr"
                exit 1
            }
            print workers
        }'
}

echo "clickhouse : $CLICKHOUSE"
echo "warm-up    : max_threads=$THREADS, memory in MiB"
echo
printf "%-34s %8s %8s %8s %8s\n" "state" "tracked" "RSS" "pooled" "Shmem"
m0="$(metric)"; printf "%-34s %8s\n" "fresh server" "$m0"
bench_query "$(query_for bench_pipe_chunk)"
sleep 1
pipe_workers="$(worker_count echo_pipe_chunked.py)"
m1="$(metric)"; printf "%-34s %8s\n" "+ pipe pool (workers=$pipe_workers)" "$m1"
bench_query "$(query_for bench_shm)"
sleep 1
shm_workers="$(worker_count echo_shm.py)"
m2="$(metric)"; printf "%-34s %8s\n" "+ shared-memory pool (workers=$shm_workers)" "$m2"
delta() { awk -v a="$1" -v b="$2" 'BEGIN{split(a,x," "); split(b,y," "); printf "%+8.1f %+8.1f %+8.1f %+8.1f", y[1]-x[1], y[2]-x[2], y[3]-x[3], y[4]-x[4]}'; }
printf "%-34s %8s\n" "delta: pipe pool" "$(delta "$m0" "$m1")"
printf "%-34s %8s\n" "delta: shared-memory pool" "$(delta "$m1" "$m2")"
echo
echo "The 'pooled' column shows the idle charge for shared memory (16 MiB per worker here)."
echo "The 'tracked' column includes other server allocations. 'Shmem' covers the whole host."
