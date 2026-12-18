#!/usr/bin/env bash
# Tags: no-darwin
# - no-darwin: the shared-memory UDF transport requires Linux

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

shm_function measure_stdout_drain executable \
    '<shared_memory_size>4096</shared_memory_size><stderr_reaction>throw</stderr_reaction><check_exit_code>0</check_exit_code>' \
    'shm_udf_noisy.py --after-answer measure-stdout-drain' | shm_functions

shm_local 'SELECT measure_stdout_drain(1);'
shm_output_contains 'stdout drain bounded'
