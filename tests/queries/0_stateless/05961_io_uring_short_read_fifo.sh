#!/usr/bin/env bash
# Tags: linux, no-fasttest
# Tag no-fasttest: the Fast test container blocks the io_uring syscalls.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
rm -f "$fifo"
mkfifo "$fifo"

# A pipe holds 64 KiB, so each read before EOF (1 MiB buffer by default) is a positive short read.
seq 1 300000 > "$fifo" &
$CLICKHOUSE_LOCAL --storage_file_read_method io_uring -q "SELECT count(), sum(x) FROM file('$fifo', 'TSV', 'x UInt64')"
# Don't hang on the FIFO open if clickhouse-local fails before opening it.
kill $! 2>/dev/null; wait
rm -f "$fifo"
