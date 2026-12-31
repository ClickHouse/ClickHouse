#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# The worker ignores EOF. Cancellation must interrupt both the frame read and the wait
# for the worker to exit. The final query confirms the client has regained control.
shm_function stalled executable_pool \
    "<shared_memory_size>4096</shared_memory_size><command_read_timeout>60000</command_read_timeout><command_termination_timeout>60</command_termination_timeout>" \
    "shm_udf_broken.py --stall quiet" | shm_functions

# Allow for startup under TSan with `ThreadFuzzer`, but stop before the 60-second
# read timeout. Propagate `timeout` through the pipeline in `shm_local`.
set -eo pipefail
CLICKHOUSE_LOCAL="timeout 45 $CLICKHOUSE_LOCAL" shm_local "
    SELECT stalled(number) FROM numbers(1) SETTINGS max_execution_time = 0.2, timeout_before_checking_execution_speed = 0;
    SELECT 'done';
"
