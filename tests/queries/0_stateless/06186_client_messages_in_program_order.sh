#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The messages of the client and the results of the queries are written in the order of the program,
# whatever the output is: a terminal, a pipe or a file. So the `Processed rows` line of a query is
# after its result and before the result of the next query.

QUERIES="SELECT 1; SELECT 2; SELECT 3"

echo "client, pipe"
$CLICKHOUSE_CLIENT --processed-rows -q "$QUERIES" | cat

echo "client, file"
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.txt"
$CLICKHOUSE_CLIENT --processed-rows -q "$QUERIES" > "$OUT"
cat "$OUT"
rm -f "$OUT"

echo "local, pipe"
$CLICKHOUSE_LOCAL --processed-rows -q "$QUERIES" | cat

# The time of `--time` and the error message are written to stderr, the rest to stdout:
# one pipe for both shows the order between the two descriptors. Only the lines of the client are kept
# (the server may send its log lines at any moment), the time is replaced, and so is the header of the error.
echo "client, stdout and stderr in one pipe"
$CLICKHOUSE_CLIENT --processed-rows --time --ignore-error -q "SELECT 1; SELECT throwIf(1, 'stop'); SELECT 3" 2>&1 \
    | grep -E '^([0-9]+|[0-9]+\.[0-9]{3}|Processed rows: [0-9]+|Received .* from server.*)$' \
    | sed -E -e 's/^[0-9]+\.[0-9]{3}$/time/' -e 's/^Received .*$/error/'
