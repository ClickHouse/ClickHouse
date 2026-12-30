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

# Root reads any file unless it drops the capabilities that bypass file permissions.
DROP_CAPS=()
[ "$(id -u)" -eq 0 ] && DROP_CAPS=(setpriv "--bounding-set=-dac_override,-dac_read_search" "--inh-caps=-dac_override,-dac_read_search")

function check_symbols()
{
    "${DROP_CAPS[@]}" "$dir/clickhouse" local --tmp --query "
        SELECT '$1', count() FROM (SELECT symbol FROM system.symbols WHERE symbol LIKE '%StorageSystemSymbols%' LIMIT 1)
        SETTINGS allow_introspection_functions = 1"
}

ln -s clickhouse.debug "$dir/clickhouse.debug"
check_symbols 'symlink loop'
rm "$dir/clickhouse.debug"

# If this file could be read, the query would fail, because it is not an ELF file.
echo 'not an ELF file' > "$dir/clickhouse.debug"
chmod 000 "$dir/clickhouse.debug"
check_symbols 'no permission to read'
