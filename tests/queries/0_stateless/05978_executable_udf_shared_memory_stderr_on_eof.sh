#!/usr/bin/env bash
# Tags: no-darwin
# - no-darwin: shared-memory regions for executable UDFs are supported only on Linux

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

for reaction in throw none; do
    shm_function "shm_eof_${reaction}" executable \
        "<shared_memory_size>4096</shared_memory_size><stderr_reaction>${reaction}</stderr_reaction>" "shm_udf_broken.py --die"
done | shm_functions

for reaction in throw none; do
    shm_local "SELECT shm_eof_${reaction}(1);"
    if grep -Fq 'Worker stopped before sending its response' "$SHM_UDF_WORK/local.out"; then
        echo "Worker diagnostic reached the query with stderr_reaction=${reaction}"
    fi
done
