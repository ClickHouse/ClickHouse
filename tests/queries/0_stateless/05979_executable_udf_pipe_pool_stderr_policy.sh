#!/usr/bin/env bash
# Tags: no-darwin
# The idle worker's exit is synchronized through `/proc`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

MARKER="$SHM_UDF_WORK/written"

function pooled_function()
{
    echo "<function><type>executable_pool</type><name>$1</name><return_type>$2</return_type>"
    echo "<argument><type>UInt64</type></argument><format>TSV</format><pool_size>1</pool_size>"
    echo "<stderr_reaction>$3</stderr_reaction><check_exit_code>0</check_exit_code><command>$4</command></function>"
}

{
    pooled_function idle_worker UInt64 none "pipe_pool_pid.py --go $SHM_UDF_WORK/write --after-go stderr-flood --bytes 32 --marker $MARKER"
    pooled_function exited_worker UInt64 none "pipe_pool_pid.py --go $SHM_UDF_WORK/exit --after-go last-words"
    pooled_function closing_worker String throw "pipe_udf.py --first-row-only --no-newline --close-stdout --read-to-eof --stderr-on-the-way-out"
} | shm_functions

shm_local "
    CREATE TABLE idle ENGINE = Memory AS SELECT idle_worker(1) AS pid;
    SELECT * FROM executable('shm_wait.sh touch $SHM_UDF_WORK/write', TSV, 'ok UInt8', (SELECT 0));
    SELECT * FROM executable('shm_wait.sh file $MARKER', TSV, 'ok UInt8', (SELECT 0));
    SELECT idle_worker(2) = (SELECT pid FROM idle);

    CREATE TABLE exited ENGINE = Memory AS SELECT exited_worker(1) AS pid;
    SELECT * FROM executable('shm_wait.sh touch $SHM_UDF_WORK/exit', TSV, 'ok UInt8', (SELECT 0));
    SELECT * FROM executable('shm_wait.sh exited', TSV, 'ok UInt8', (SELECT pid FROM exited));
    SELECT exited_worker(2) != (SELECT pid FROM exited);

    SELECT closing_worker(7);
"
shm_log_contains "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
shm_log_contains "last words of the worker"
shm_output_contains "complaining on the way out"
