#!/usr/bin/env bash

# A JSONColumns block whose columns are all skipped as unknown still has the rows of those columns,
# so a full read must not cache a zero row count for the file.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}"_*' EXIT

SETTINGS="use_cache_for_count_from_files = 1, optimize_count_from_files = 1, optimize_trivial_count_query = 1, input_format_skip_unknown_fields = 1"

check()
{
    local format=$1 file="${DATA_FILE}_$1"
    printf "$2" > "${file}"
    # A cache entry is dropped when the file is not older than the entry.
    touch -d '2020-01-01' "${file}"
    echo "-- ${format}"
    ${CLICKHOUSE_LOCAL} -m --query "
    SELECT * FROM file('${file}', '${format}', 'b UInt8') SETTINGS ${SETTINGS};
    SELECT count() FROM file('${file}', '${format}', 'a UInt8') SETTINGS ${SETTINGS};"
}

check JSONColumns '{"a":[1,2,3]}'
check JSONColumnsWithMetadata '{"meta":[{"name":"a","type":"UInt8"}],"data":{"a":[1,2,3]},"rows":3}'
