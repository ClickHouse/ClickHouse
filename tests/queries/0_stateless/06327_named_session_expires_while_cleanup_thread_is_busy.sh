#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: uses a server-wide failpoint, so it must run alone
# Tag no-parallel: uses a server-wide failpoint that pauses the drop of every MergeTree table

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A named session expires after its `session_timeout` even while the thread that closes the expired sessions is busy.

failpoint="merge_tree_drop_all_data_pause_before_removing_parts"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT ${failpoint}" 2>/dev/null
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT ${failpoint}"

# When session A expires, the cleanup thread drops its temporary table and stops at the failpoint.
# Session A is not used again while the failpoint is enabled.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_a&session_timeout=1" --data-binary "CREATE TEMPORARY TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x"
if ! timeout 60 ${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"; then
    echo "No thread stopped at ${failpoint}"
    exit 1
fi
# Another drop may have stopped at the failpoint first: session A is closed at most 3 seconds after its request.
sleep 4

# Session B expires while the cleanup thread is stopped.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_b&session_timeout=1" --data-binary "SELECT 1"
sleep 3
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_b&session_check=1" --data-binary "SELECT 1" | grep -c -F 'SESSION_NOT_FOUND'
