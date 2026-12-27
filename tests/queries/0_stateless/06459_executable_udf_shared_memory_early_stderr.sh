#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# A diagnostic must reach the client even if the worker stops responding
# before or after a control frame, or the result has the wrong row count.
settings='<shared_memory_size>4096</shared_memory_size><stderr_reaction>throw</stderr_reaction>
    <command_read_timeout>60000</command_read_timeout><command_termination_timeout>60</command_termination_timeout>'
{
    shm_function early_stderr executable "$settings" 'shm_udf.py --stderr-at-startup --linger 60'
    shm_function bad_rows executable "$settings" 'shm_udf.py --stderr-at-startup --duplicate-rows --linger 60'
    shm_function no_frame executable "$settings" 'shm_udf_broken.py --stall chatty'
} | shm_functions

# Allow for startup and three exceptions under TSan with `ThreadFuzzer`, but stop
# before the worker's 60-second wait. Propagate `timeout` through the pipeline in `shm_local`.
set -eo pipefail
CLICKHOUSE_LOCAL="timeout 45 $CLICKHOUSE_LOCAL" shm_local "
    SELECT early_stderr(1);
    SELECT bad_rows(1);
    SELECT no_frame(1);
    SELECT 'done';
"
shm_output_contains 'starting up'
grep -qF 'still here' "$SHM_UDF_WORK/local.out" && echo 'worker diagnostic'
