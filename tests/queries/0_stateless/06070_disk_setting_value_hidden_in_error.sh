#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A rejected `disk` setting value is shown in the error with its arguments hidden, also short ones.

DISK="disk(type = 's3', endpoint = 'http://localhost:11111/test/', access_key_id = 'clickhouse', secret_access_key = 'shortpw')"

check()
{
    local error
    # The client echoes the failed query unmasked in this version, so skip that line.
    error=$(${CLICKHOUSE_CLIENT} --query "$2" 2>&1 | grep -v '^(query: ')
    if echo "$error" | grep -qF "while setting" && echo "$error" | grep -qF "secret_access_key = '[HIDDEN]'" && ! echo "$error" | grep -qF "shortpw"; then
        echo "$1: hidden"
    else
        echo "$1: unexpected error: $error"
    fi
}

check "query setting" "SELECT 1 SETTINGS format_avro_schema_registry_url = ${DISK}"
check "table setting" "CREATE TABLE table_with_disk_setting (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = ${DISK}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS table_with_disk_setting"
