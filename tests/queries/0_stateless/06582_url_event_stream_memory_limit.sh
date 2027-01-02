#!/usr/bin/env bash
# Tags: no-asan, no-tsan, no-msan
# no-asan, no-tsan, no-msan: the memory tracker does not count `operator new` under these sanitizers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One event of 64 MB is collected in a `String`. Its only field is not a column of the table, so nothing else needs much memory.
URL="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?framing_output_format=EventStream&query=SELECT+repeat(repeat('a',64),1000000)+AS+y+FORMAT+JSONEachRow"

for limit in 20M 1G
do
    $CLICKHOUSE_CLIENT --query "
        SELECT x FROM url(\$\$${URL}\$\$, JSONEachRow, 'x UInt8')
        SETTINGS framing_input_format = 'EventStream', max_memory_usage = '$limit'" 2>&1 | grep -o -m1 -E "MEMORY_LIMIT_EXCEEDED|^0$"
done
