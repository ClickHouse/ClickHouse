#!/usr/bin/env bash
# Tags: no-darwin
# - no-darwin: shared-memory regions for executable UDFs are supported only on Linux

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

shm_function late_stderr executable \
    '<shared_memory_size>4096</shared_memory_size><stderr_reaction>throw</stderr_reaction><command_termination_timeout>0</command_termination_timeout>' \
    'shm_udf_noisy.py --after-answer complain-during-cleanup' | shm_functions

shm_local 'SELECT late_stderr(1);'
shm_output_contains 'complaining during cleanup'
