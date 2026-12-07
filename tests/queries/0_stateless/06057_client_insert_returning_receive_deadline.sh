#!/usr/bin/env bash

# The client waits for the result of `INSERT ... RETURNING` in bounded polling intervals. It must
# not wait past `receive_timeout`: here the result arrives after 1.8 seconds, the timeout is 1.5
# seconds, and the polling interval is one second, so a poll started after the first second must
# not accept the packet that arrives after the deadline.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INFILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_receive_deadline.tsv"
trap 'rm -f "$INFILE"' EXIT

echo 1 > "$INFILE"

$CLICKHOUSE_CLIENT --receive_timeout=1 --interactive_delay=100000000 --query "
    SET receive_timeout = 1.5;
    INSERT INTO FUNCTION null('x UInt64') RETURNING (SELECT sleep(1.8))
    FROM INFILE '$INFILE' FORMAT TSV" 2>&1 | grep -o -m1 'TIMEOUT_EXCEEDED'
