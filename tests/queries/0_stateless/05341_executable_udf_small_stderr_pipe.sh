#!/usr/bin/env bash
# Tags: no-darwin
# - no-darwin: pipe resizing and the blocked-writer probe require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# A two-page pipe is the kernel default after the per-user pipe budget is exceeded. On a machine
# with 4 KiB pages, reading the capped diagnostic and the remaining page takes 4 KiB each. Both
# reads must count toward deciding whether a writer can still be finishing a blocked burst.
GO="$SHM_UDF_WORK/go"
BURST_BYTES=$((8 * $(getconf PAGESIZE)))

shm_functions <<EOF
<function>
    <type>executable_pool</type>
    <name>small_stderr_pipe</name>
    <argument><type>UInt64</type></argument>
    <return_type>UInt64</return_type>
    <format>TabSeparated</format>
    <pool_size>1</pool_size>
    <use_shared_memory>1</use_shared_memory>
    <shared_memory_size>4096</shared_memory_size>
    <stderr_reaction>log_last</stderr_reaction>
    <command_read_timeout>5000</command_read_timeout>
    <command>shm_udf_noisy.py --report-pid --go $GO --after-answer stderr-flood --pipe-pages 2 --bytes $BURST_BYTES</command>
</function>
EOF

# Borrow the worker while it is blocked writing to stderr. Under `log_last` the pool may
# replace it if the burst outlasts the drain budget. The next borrow is clean and must
# reuse whichever worker answered the second request.
shm_local "
    CREATE TABLE pids (request UInt8, pid UInt64) ENGINE = Memory;
    INSERT INTO pids SELECT 0, small_stderr_pipe(0);
    SELECT * FROM executable('shm_wait.sh touch $GO', TSV, 'ok UInt8', (SELECT 0));
    SELECT * FROM executable('shm_wait.sh blocked', TSV, 'ok UInt8', (SELECT any(pid) FROM pids));
    INSERT INTO pids SELECT 1, small_stderr_pipe(1);
    INSERT INTO pids SELECT 2, small_stderr_pipe(2);
    SELECT count(), uniqExact(pid) FROM pids WHERE request > 0;
    SELECT anyIf(pid, request = 0), anyIf(pid, request = 1) FROM pids
        INTO OUTFILE '$SHM_UDF_WORK/pids.tsv' FORMAT TSV;
"
shm_log_contains "had unread output on its stderr when it was borrowed, so it was written after the response"

read -r first second < "$SHM_UDF_WORK/pids.tsv" || exit 1
discarded=$(shm_log_contains "(pid $first) had unread output on its stderr when it was borrowed under stderr_reaction 'log_last'")
if (( (first != second) != discarded )); then
    echo "Unexpected worker change: first=$first second=$second discarded=$discarded"
    exit 1
fi
