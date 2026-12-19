#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A compressed log with a daily rotation is rotated at most once in a run, not on every message after the first rotation.

dir="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME"
rm -rf "$dir"
mkdir -p "$dir"

cat > "$dir/config.xml" <<XML
<clickhouse>
    <logger>
        <level>trace</level>
        <console>false</console>
        <async>false</async>
        <log>$dir/server.log</log>
        <stream_compress>true</stream_compress>
        <rotation>daily</rotation>
        <count>1000</count>
    </logger>
    <path>$dir/data/</path>
</clickhouse>
XML

# An empty log from two days ago is due for the daily rotation.
touch -d '2 days ago' "$dir/server.log.lz4"

$CLICKHOUSE_LOCAL --config-file "$dir/config.xml" --query 'SELECT 1' 2>&1 | grep -vF 'Logging trace to'

ls "$dir" | grep -cE '^server\.log\.[0-9]+\.lz4$'

rm -rf "$dir"
