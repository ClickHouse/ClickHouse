#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# A non-increasing growth request violates the protocol. The worker and its
# region must be discarded even if the whole response frame was readable.
shm_function invalid_growth executable_pool \
    "<pool_size>1</pool_size><shared_memory_size>4096</shared_memory_size><shared_memory_max_size>8192</shared_memory_max_size>" \
    "shm_udf_region.py --request-current-size" | shm_functions

shm_local "
    SELECT invalid_growth(1);
    SELECT count() FROM shm_regions;
"
