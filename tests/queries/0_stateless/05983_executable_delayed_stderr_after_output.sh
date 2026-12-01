#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

{
    echo "<function><type>executable</type><name>late_stderr</name><return_type>String</return_type>"
    echo "<argument><type>UInt64</type></argument><format>TabSeparated</format>"
    echo "<stderr_reaction>throw</stderr_reaction><command_termination_timeout>0</command_termination_timeout>"
    echo "<command>pipe_udf.py --close-stdout --pause 0.03 --stderr-on-the-way-out --exit-delay 5 --exit-code 7</command></function>"
} | shm_functions

# Preserve both the original format exception and the diagnostic from the worker.
shm_local "SELECT * FROM executable('pipe_udf.py --truncated-native', Native, 'x UInt64', SETTINGS stderr_reaction = 'log_last');"
shm_output_contains 'format diagnostic'
shm_log_contains 'Executable generates stderr at the end: format diagnostic'

# The worker exits with code 7 if allowed to finish cleanup. The exception must come from stderr.
shm_local 'SELECT late_stderr(1);'
shm_output_contains 'complaining on the way out'
