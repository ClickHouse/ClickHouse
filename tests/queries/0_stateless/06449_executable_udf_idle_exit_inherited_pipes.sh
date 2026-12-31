#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs and the process state check require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# The worker exits between queries but its descendant keeps the pipes open. The
# next request needs a replacement even though stdout does not report a hangup.
go="$SHM_UDF_WORK/go"
shm_function idle_exit executable_pool \
    "<pool_size>1</pool_size><shared_memory_size>4096</shared_memory_size>" \
    "shm_udf_noisy.py --report-pid --go $go --after-answer exit-leaving-pipes-open" | shm_functions

shm_local "
    CREATE TABLE pids (pid UInt64) ENGINE = Memory;
    INSERT INTO pids SELECT toUInt64(idle_exit(1));
    SELECT * FROM executable('shm_wait.sh touch $go', TSV, 'ok UInt8', (SELECT 0));
    SELECT * FROM executable('shm_wait.sh exited', TSV, 'ok UInt8', (SELECT pid FROM pids));
    SELECT toUInt64(idle_exit(2)) != pid FROM pids;
"
