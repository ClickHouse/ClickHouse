#!/usr/bin/env bash
# A full-definition `ATTACH TABLE` is CREATE-like user input, so an experimental codec
# in the codec-valued MergeTree settings must require its `enable_<family>_codec` setting 
# as well, unlike a short `ATTACH TABLE t` that reads the definition from stored metadata.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Generate a random UUID to avoid collisions in Atomic databases.
UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

# The table lives in a clickhouse-local data directory, where a full-definition ATTACH runs.
local_query()
{
    $CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/04617_data" "$@"
}

# The gate applies to a full-definition ATTACH without the setting.
# -m1 because the error message may contain the error code name multiple times.
local_query --enable_zxc_codec 0 -q "ATTACH TABLE t_zxc_attach_full UUID '${UUID}' (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS default_compression_codec = 'ZXC';" 2>&1 | grep -m 1 -o -F 'BAD_ARGUMENTS'
local_query --enable_zxc_codec 0 -q "ATTACH TABLE t_zxc_attach_full UUID '${UUID}' (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS marks_compression_codec = 'ZXC';" 2>&1 | grep -m 1 -o -F 'BAD_ARGUMENTS'
local_query --enable_zxc_codec 0 -q "ATTACH TABLE t_zxc_attach_full UUID '${UUID}' (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS primary_key_compression_codec = 'ZXC';" 2>&1 | grep -m 1 -o -F 'BAD_ARGUMENTS'

# With the setting enabled, the same full-definition ATTACH works.
# `send_logs_level=fatal` suppresses the "full table definition is not recommended" warning.
local_query --enable_zxc_codec 1 --send_logs_level fatal -q "ATTACH TABLE t_zxc_attach_full UUID '${UUID}' (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS default_compression_codec = 'ZXC';"
local_query -q "INSERT INTO t_zxc_attach_full SELECT number FROM numbers(1000);"
local_query -q "SELECT count(), sum(x) FROM t_zxc_attach_full;"

# The short ATTACH (stored metadata) still works without the setting.
local_query --enable_zxc_codec 0 -q "DETACH TABLE t_zxc_attach_full; ATTACH TABLE t_zxc_attach_full;"
local_query -q "SELECT count(), sum(x) FROM t_zxc_attach_full;"

local_query -q "DROP TABLE t_zxc_attach_full;"
rm -rf "${CLICKHOUSE_TMP:?}/04617_data"
