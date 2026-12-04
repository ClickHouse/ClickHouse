#!/usr/bin/env bash
# Tags: no-fasttest

# A memory limit hit while `system.certificates` builds a row fails the query with MEMORY_LIMIT_EXCEEDED,
# instead of leaving the columns with different sizes (LOGICAL_ERROR in `Chunk`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

unexpected=0
start=$SECONDS
for _ in {1..100}; do
    out=$($CLICKHOUSE_CLIENT --send_logs_level=fatal --memory_tracker_fault_probability=0.002 --max_untracked_memory=0 \
          --max_threads=1 -q "SELECT count() FROM system.certificates" 2>&1)
    if [[ "$out" == *LOGICAL_ERROR* ]] || { ! [[ "$out" =~ ^[0-9]+$ ]] && [[ "$out" != *MEMORY_LIMIT_EXCEEDED* ]]; }; then
        echo "unexpected: $out"
        unexpected=1
    fi
    (( SECONDS - start < 60 )) || break
done
[ $unexpected -eq 0 ] && echo OK

$CLICKHOUSE_CLIENT -q "SELECT 1"
