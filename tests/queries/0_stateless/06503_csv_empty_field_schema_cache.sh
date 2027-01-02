#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv"
trap 'rm -f "$file"' EXIT
printf '1,2020-01-01\n2,\n' > "$file"
# The file must predate the cache entry for the second query to reuse it.
touch -d '2020-01-01' "$file"

${CLICKHOUSE_LOCAL} -m --query "
    SET schema_inference_use_cache_for_file = 1, schema_inference_make_columns_nullable = 1,
        input_format_try_infer_dates = 1, input_format_csv_detect_header = 0;
    SELECT toTypeName(c2), isNull(c2) FROM file('$file', CSV) WHERE c1 = 2
    SETTINGS input_format_csv_empty_as_default = 1;
    SELECT toTypeName(c2), length(c2) FROM file('$file', CSV) WHERE c1 = 2
    SETTINGS input_format_csv_empty_as_default = 0;"
