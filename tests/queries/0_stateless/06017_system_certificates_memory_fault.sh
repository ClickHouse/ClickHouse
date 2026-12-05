#!/usr/bin/env bash
# Tags: no-fasttest, long
# Tag no-fasttest: needs the CA certificates directory of the server image.

# An allocation failure in the middle of a row of system.certificates must not be ignored with the row half inserted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

for _ in {1..500}; do
    echo "SELECT count() FROM system.certificates;"
done | $CLICKHOUSE_CLIENT --ignore-error --send_logs_level=fatal --memory_tracker_fault_probability=0.0003 \
    --max_untracked_memory=0 --max_threads=1 2>&1 | grep -c "LOGICAL_ERROR"

$CLICKHOUSE_CLIENT -q "SELECT 1"
