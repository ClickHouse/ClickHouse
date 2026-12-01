#!/usr/bin/env bash
# Tags: no-darwin

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

for type in executable executable_pool; do
    shm_function late_diagnostic "$type" \
        "<shared_memory_size>4096</shared_memory_size><stderr_reaction>throw</stderr_reaction>" \
        "shm_udf_broken.py --die after-stdin-eof" | shm_functions
    shm_local 'SELECT late_diagnostic(1);'
    shm_output_contains 'Worker diagnostic after stdin EOF'
done
