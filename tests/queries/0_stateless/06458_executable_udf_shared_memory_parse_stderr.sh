#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# The control frame is valid. The diagnostic should accompany the exception
# from parsing or counting the rows inside the shared-memory region.
settings='<shared_memory_size>4096</shared_memory_size><stderr_reaction>log_last</stderr_reaction>'
{
    shm_function bad_value executable_pool "$settings" 'shm_udf.py --stderr-at-startup' | sed 's@<return_type>String@<return_type>UInt64@'
    shm_function extra_rows executable_pool "$settings" 'shm_udf.py --stderr-at-startup --duplicate-rows'
    shm_function missing_rows executable_pool "$settings" 'shm_udf.py --stderr-at-startup --first-row-only'
} | shm_functions
for fn in bad_value extra_rows missing_rows; do
    shm_local "SELECT $fn(number) FROM numbers(2) FORMAT Null;" >/dev/null
    if [[ $fn == bad_value ]]; then
        shm_output_contains 'CANNOT_PARSE'
    else
        shm_output_contains 'wrong result'
    fi
    shm_output_contains 'starting up'
done

shm_function short_result executable '<shared_memory_size>4096</shared_memory_size><stderr_reaction>log_last</stderr_reaction>' \
    'shm_udf.py --stderr-at-startup --first-row-only' | shm_functions
shm_local 'SELECT short_result(number) FROM numbers(2) FORMAT Null;' >/dev/null
shm_output_contains 'starting up'
shm_output_contains 'wrong result'
