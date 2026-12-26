#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A log file that has reached the rotation size becomes a gzip archive with exactly its bytes,
# and the archive of the previous rotation is renamed and stays intact.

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
        <size>1M</size>
        <count>10</count>
    </logger>
    <path>$dir/data/</path>
</clickhouse>
XML

function run_local()
{
    local output
    output=$($CLICKHOUSE_LOCAL --config-file "$dir/config.xml" --query 'SELECT 1' 2>&1)
    echo "${output//$dir/DIR}"
}

# The file is over the limit before the program starts, so the first message of the program rotates it,
# and the program writes much less than the limit: there is exactly one rotation per run.
seq -f 'the first part, line %.0f of the log file before the rotation' 1 20000 > "$dir/server.log"
cp "$dir/server.log" "$dir/before_first_rotation"
run_local
gzip -dc "$dir/server.log.0.gz" | cmp - "$dir/before_first_rotation" && echo 'the first archive has the bytes of the log file'

seq -f 'the second part, line %.0f of the log file before the rotation' 1 20000 >> "$dir/server.log"
cp "$dir/server.log" "$dir/before_second_rotation"
run_local
gzip -dc "$dir/server.log.0.gz" | cmp - "$dir/before_second_rotation" && echo 'the second archive has the bytes of the log file'
gzip -dc "$dir/server.log.1.gz" | cmp - "$dir/before_first_rotation" && echo 'the first archive is intact under its new name'

ls "$dir" | grep -F 'server.log'

rm -rf "$dir"
