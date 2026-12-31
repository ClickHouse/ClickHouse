#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# The requested mapping fits the cap. The worker has already extended the file
# one byte beyond it, without changing its size in pages.
shm_function overlong_file executable_pool \
    '<pool_size>1</pool_size><shared_memory_size>16</shared_memory_size><shared_memory_max_size>32</shared_memory_max_size>' \
    'shm_udf_region.py --extend-to 33 --request-size 24' | shm_functions

shm_local "
    SELECT overlong_file(1);
    SELECT count() FROM shm_regions;
"
shm_output_contains 'exceeding shared_memory_max_size'
