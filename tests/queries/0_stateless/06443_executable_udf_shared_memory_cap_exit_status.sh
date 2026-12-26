#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# The worker answers normally and keeps stdout open. Exceeding the size cap makes the
# server close stdin, and only then does the worker write its diagnostic and exit.
shm_function shm_over_cap executable_pool \
    "<shared_memory_size>4096</shared_memory_size><check_exit_code>1</check_exit_code><stderr_reaction>log_last</stderr_reaction>" \
    "shm_udf_region.py --extend double --fail-on-eof" | shm_functions

shm_local "SELECT shm_over_cap(1);"
shm_output_contains "return code 42"
shm_output_contains "worker cleanup failed"
