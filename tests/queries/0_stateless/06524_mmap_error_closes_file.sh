#!/usr/bin/env bash
# Tags: linux

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Files in /sys cannot be mapped into memory.
FILE=/sys/devices/system/cpu/online
FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
rm -f "$FIFO"
mkfifo "$FIFO"

# The last query keeps the process running until the FIFO is closed.
$CLICKHOUSE_LOCAL --storage_file_read_method=mmap -q "
    SELECT notEmpty(line) FROM file('$FILE', 'LineAsString', 'line String');
    SELECT value > 0 FROM system.events WHERE event = 'CreatedReadBufferMMapFailed';
    SELECT * FROM file('$FIFO', 'LineAsString', 'line String');
" &
PID=$!

exec {fifo_fd}> "$FIFO"
echo "Open descriptors: $(readlink /proc/$PID/fd/* | grep -c -F "$FILE")"
exec {fifo_fd}>&-
wait $PID || echo "clickhouse-local failed"

rm "$FIFO"
