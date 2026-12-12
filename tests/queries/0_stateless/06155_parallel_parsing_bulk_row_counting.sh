#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The segmentation engines of parallel parsing count rows ending with '\n' 64 bytes at a time (`skipRowsThatCanNotEndSegment`)
# and fall back to their per-row search at quotes, escapes and '\r'. The data and the row numbers must not depend on it,
# wherever these characters fall relative to the 64-byte blocks and the segment ends.

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Strings of varying length with the special characters of the formats at varying positions.
STRINGS="SELECT concat(repeat('a', number % 150), ['', '\\\\', '\"', '\r', ';', '\t', '\n', ','][1 + number % 8], repeat('b', number % 67), 'z') AS s, toString(number) AS n FROM numbers(3000)"

${CLICKHOUSE_LOCAL} --query "
    INSERT INTO FUNCTION file('${PREFIX}.txt', TSVRaw, 's String') SELECT replaceAll(replaceAll(s, '\n', ''), '\t', '') FROM (${STRINGS});
    INSERT INTO FUNCTION file('${PREFIX}.tsv', TSV, 's String, n String') ${STRINGS};
    INSERT INTO FUNCTION file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String') ${STRINGS};
    INSERT INTO FUNCTION file('${PREFIX}.csv', CSV, 's String, n String') ${STRINGS};
    INSERT INTO FUNCTION file('${PREFIX}.csv_crlf', CSV, 's String, n String') ${STRINGS} SETTINGS output_format_csv_crlf_end_of_line = 1;
"

# All variants run in one process; they must give the result of the first one, read without parallel parsing.
function check()
{
    local file=$1 format=$2 structure=$3 extra=$4
    local query="SELECT count(), sum(cityHash64(*, _row_number)) FROM file('${PREFIX}.${file}', ${format}, '${structure}')"
    local queries="${query} SETTINGS input_format_parallel_parsing = 0 ${extra};"
    for chunk in 1 1000 65536; do
        for block in 1 7 65409; do
            queries+="${query} SETTINGS input_format_parallel_parsing = 1, max_threads = 4,
                min_chunk_bytes_for_parallel_parsing = ${chunk}, max_block_size = ${block} ${extra};"
        done
    done
    echo "${format} ${file}: $(${CLICKHOUSE_LOCAL} --query "${queries}" 2>&1 | sort | uniq -c | sed 's/^ *//')"
}

check txt LineAsString 'line String' ''
check txt Regexp 's String' ", format_regexp = '(.*)', format_regexp_escaping_rule = 'Raw'"
check txt TSVRaw 's String' ''
check tsv TSV 's String, n String' ''
check csv CSV 's String, n String' ''
check csv_crlf CSV 's String, n String' ''

# `WithNames` formats number the rows differently with and without parallel parsing, so only the data is compared for them.
${CLICKHOUSE_LOCAL} --query "
    SELECT count(), sum(cityHash64(*)) FROM file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String') SETTINGS input_format_parallel_parsing = 0;
    SELECT count(), sum(cityHash64(*)) FROM file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String')
        SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1, max_threads = 4"

rm -f "${PREFIX}".*
