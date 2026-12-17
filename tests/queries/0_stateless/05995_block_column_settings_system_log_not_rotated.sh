#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The block column settings enabled by the server configuration must not make a system log replace its table at every flush.

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}"

echo "<clickhouse>
    <merge_tree>
        <enable_block_number_column>1</enable_block_number_column>
        <enable_block_offset_column>1</enable_block_offset_column>
    </merge_tree>
    <query_log>
        <database>system</database>
        <table>query_log</table>
        <flush_interval_milliseconds>600000</flush_interval_milliseconds>
    </query_log>
</clickhouse>" > "${DATA_DIR}/config.xml"

$CLICKHOUSE_LOCAL --path "${DATA_DIR}/data" --config-file "${DATA_DIR}/config.xml" --query "
    SYSTEM FLUSH LOGS query_log;
    SYSTEM FLUSH LOGS query_log;
    SYSTEM FLUSH LOGS query_log;
    SELECT name FROM system.tables WHERE database = 'system' AND name LIKE 'query\\\\_log%' ORDER BY name;
"

rm -rf "${DATA_DIR}"
