#!/usr/bin/env bash

# A zero `receive_timeout` disables the receive deadline. The client must keep waiting for the
# result of `INSERT ... RETURNING` while the server pauses between packets, instead of failing
# with `TIMEOUT_EXCEEDED` at once.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INFILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_zero_receive_timeout.tsv"
trap 'rm -f "$INFILE"' EXIT

echo 1 > "$INFILE"

$CLICKHOUSE_CLIENT --receive_timeout=0 --query "
    INSERT INTO FUNCTION null('x UInt64') RETURNING (SELECT sleep(1))
    FROM INFILE '$INFILE' FORMAT TSV"
echo "exit code: $?"
