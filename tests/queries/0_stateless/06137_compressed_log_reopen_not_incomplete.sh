#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Reopening a cleanly closed compressed log must not move it aside as `.incomplete`.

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
        <size>100M</size>
        <count>1</count>
    </logger>
    <path>$dir/data/</path>
</clickhouse>
XML

for _ in 1 2 3; do
    $CLICKHOUSE_LOCAL --config-file "$dir/config.xml" --query 'SELECT 1' 2>&1 | grep -vF 'Logging trace to'
done

ls "$dir" | grep -F 'server.log'

rm -rf "$dir"
