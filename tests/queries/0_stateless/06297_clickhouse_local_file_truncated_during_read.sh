#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv"
FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
rm -f "$DATA_FILE" "$FIFO"

$CLICKHOUSE_LOCAL -q "SELECT number, repeat('x', 1000) FROM numbers(20000) INTO OUTFILE '$DATA_FILE' FORMAT TSV"
mkfifo "$FIFO"

# The reader stalls on the full pipe after a few MB, the file shrinks under it, then the reader continues.
$CLICKHOUSE_LOCAL --max_threads=1 --max_block_size=1000 --input_format_parallel_parsing=0 \
    -q "SELECT * FROM file('$DATA_FILE', TSV, 'n UInt64, s String') FORMAT TSV" > "$FIFO" 2>/dev/null &
PID=$!
# Let bash pick the descriptor: under CI, shell_config.sh sends the xtrace output to fd 3.
exec {fifo_fd}<"$FIFO"
head -c 1000000 <&"$fifo_fd" | wc -c
truncate -s 4096 "$DATA_FILE"
cat <&"$fifo_fd" > /dev/null
exec {fifo_fd}<&-
wait $PID
RC=$?
[ "$RC" -lt 128 ] && echo "not killed by a signal" || echo "killed by signal $((RC - 128))"

rm -f "$DATA_FILE" "$FIFO"
