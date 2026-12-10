#!/usr/bin/env bash
# Tags: no-darwin
# - no-darwin: shared-memory regions for executable UDFs are supported only on Linux

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

for reaction in throw none log log_first log_last; do
    shm_function "shm_eof_${reaction}" executable \
        "<shared_memory_size>4096</shared_memory_size><stderr_reaction>${reaction}</stderr_reaction>" "shm_udf_broken.py --die long"
done | shm_functions

for reaction in throw none log log_first log_last; do
    shm_local "SELECT shm_eof_${reaction}(1);"
    if grep -Fq 'Worker stopped before sending its response' "$SHM_UDF_WORK/local.out"; then
        echo "Query received the start of stderr with stderr_reaction=${reaction}"
    fi
    if grep -Fq 'End of worker diagnostic' "$SHM_UDF_WORK/local.out"; then
        echo "Query received the end of stderr with stderr_reaction=${reaction}"
    fi
    case "$reaction" in
        none|log)
            shm_log_contains 'Worker stopped before sending its response'
            shm_log_contains 'End of worker diagnostic'
            ;;
        log_first) shm_log_contains 'Executable generates stderr at the beginning: Worker stopped before sending its response' ;;
        log_last) grep -F 'Executable generates stderr at the end:' "$SHM_UDF_WORK/local.log" | grep -Fc 'End of worker diagnostic' ;;
    esac
done
