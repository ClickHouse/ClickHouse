#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A named pipe as the log file is not rotated by size or interval: its reader receives the messages and the program exits.

dir="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME"
rm -rf "$dir"
mkdir -p "$dir"
for rotation in "100M" "100M,daily"; do
    mkfifo "$dir/server.log"

    # The reader keeps the pipe open, so that opening it for writing does not wait.
    timeout 60 cat "$dir/server.log" > "$dir/received.txt" &
    reader_pid=$!

    timeout -k 5 30 $CLICKHOUSE_LOCAL --path="$dir/data" --logger.log="$dir/server.log" --logger.level=trace --query "SELECT 1" -- --logger.rotation="$rotation" < /dev/null 2> /dev/null
    echo "$rotation exit code: $?"

    [ -p "$dir/server.log" ] && echo "the log is still a named pipe"
    wait "$reader_pid"
    grep -q -F 'executeQuery' "$dir/received.txt" && echo "the reader received the messages"

    grep -q -F "# Log file created/rotated" "$dir/received.txt" && echo "unexpected header in the pipe"
    rm -f "$dir/server.log" "$dir/received.txt"
done

rm -rf "$dir"
