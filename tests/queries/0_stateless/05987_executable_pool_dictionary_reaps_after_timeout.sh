#!/usr/bin/env bash
# Tags: no-darwin
# The helper checks whether the worker was reaped through Linux procfs.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

shm_functions </dev/null
pid_file="$SHM_UDF_WORK/worker.pid"

# Two keys, one answer. The worker closes stdout and takes time to finish, so ClickHouse
# signals it at the end of its grace period. Check that the parent collects its exit status.
shm_local "
    CREATE DICTIONARY short_answer (input UInt64, result String) PRIMARY KEY input
    SOURCE(EXECUTABLE_POOL(
        COMMAND 'pipe_udf.py --with-key --first-row-only --close-stdout --pause 5 --pid-file $pid_file'
        FORMAT 'TabSeparated' EXECUTE_DIRECT 1 POOL_SIZE 1 CHECK_EXIT_CODE 1 COMMAND_TERMINATION_TIMEOUT 0))
    LAYOUT(DIRECT());
    SELECT dictGet('short_answer', 'result', number) FROM numbers(2) FORMAT Null;
    SELECT * FROM executable('shm_wait.sh reaped', TSV, 'ok UInt8',
        (SELECT pid FROM file('$pid_file', TSV, 'pid UInt64')));
"
