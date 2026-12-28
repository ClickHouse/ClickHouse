#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The symbols are read from a separate debug info file next to the executable, if there is one.
# The file is optional: if it cannot be used, the symbols of the executable itself are read.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$dir"
trap 'rm -rf "$dir"' EXIT

# The file is searched next to the resolved path of the executable, so a symlink to the executable is not enough.
binary=$(realpath "$CLICKHOUSE_BINARY")
ln "$binary" "$dir/clickhouse" 2>/dev/null || cp "$binary" "$dir/clickhouse"

function check_symbols()
{
    "$dir/clickhouse" local --tmp --query "
        SELECT '$1', count() FROM (SELECT symbol FROM system.symbols LIMIT 1)
        SETTINGS allow_introspection_functions = 1"
}

ln -s clickhouse.debug "$dir/clickhouse.debug"
check_symbols 'symlink loop'
rm "$dir/clickhouse.debug"

# For root the file is readable, but its build id is different, so it is not used either.
cp "$(type -P true)" "$dir/clickhouse.debug"
chmod 000 "$dir/clickhouse.debug"
check_symbols 'no permission to read'
