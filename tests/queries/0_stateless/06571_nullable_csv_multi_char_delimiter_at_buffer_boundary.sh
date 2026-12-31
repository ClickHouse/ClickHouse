#!/usr/bin/env bash

# CSV fields that are NULL or only start like NULL, before a multi-character delimiter.
# The end of the read buffer must not change the result.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR:?}"
mkdir -p "$DIR"
trap 'rm -rf "${DIR:?}"' EXIT

printf '%s\n%s\n%s' '\N||\N;;' '\||\;;' '\x||ab;;' > "$DIR/data"
# shellcheck disable=SC2016
printf '%s' '${a:CSV}||${b:CSV};;' > "$DIR/row_format"

function queries()
{
    local format buffer_size
    for format in CustomSeparated Template; do
        for buffer_size in {1..24}; do
            echo "SELECT '$format', groupArray(tuple(a, b)) FROM file('$DIR/data', '$format', 'a Nullable(String), b String')
                SETTINGS storage_file_read_method = 'pread', max_read_buffer_size = $buffer_size, input_format_parallel_parsing = 0,
                    format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||',
                    format_custom_row_after_delimiter = ';;', format_custom_row_between_delimiter = '\\n',
                    format_template_row = '$DIR/row_format', format_template_rows_between_delimiter = '\\n';"
        done
    done
}

$CLICKHOUSE_LOCAL -q "$(queries)" | uniq -c | sed 's/^ *//'
