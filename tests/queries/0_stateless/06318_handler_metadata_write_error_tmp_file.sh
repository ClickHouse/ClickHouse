#!/usr/bin/env bash
# Tags: no-llvm-coverage
# no-llvm-coverage: the file size limit below would also cut the coverage profile.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A failed write of the local handler metadata can leave its temporary file, and a retry with the same name removes it first.
# The file size limit fails the write of the long handler, but lets the short one through.

dir="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "${dir:?}"
mkdir -p "$dir"
trap 'rm -rf "${dir:?}"' EXIT

query="
CREATE HANDLER h URL '/h' AS SELECT '$(printf '%*s' 65536 '' | tr ' ' x)';
CREATE HANDLER h URL '/h' AS SELECT 1;
"

(
    ulimit -c 0
    trap '' XFSZ
    ulimit -f 16
    $CLICKHOUSE_LOCAL --path "$dir" --ignore-error --query "$query"
) 2>&1 | grep -o -F -e 'CANNOT_WRITE_TO_FILE_DESCRIPTOR' -e 'CANNOT_OPEN_FILE'

ls "$dir/handlers"
$CLICKHOUSE_LOCAL --path "$dir" --query "SELECT name, query FROM system.handlers"
