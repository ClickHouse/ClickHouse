#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The segmentation engines of `LineAsString`, `Regexp`, `TSV` and `TSKV` count rows ending with '\n' 64 bytes at a time
# (`RowSkipper`) and fall back to their per-row search at "\n\r" and at the ends of buffers and segments. An escape or a '\r'
# can change where a row ends in `TSV`, `TSVRaw` and `TSKV`. The data and the row numbers must not depend on the bulk counting,
# wherever these characters fall relative to the 64-byte blocks and the segment ends.

# With `min_chunk_bytes_for_parallel_parsing` of a few bytes, parallel parsing passes thousands of tiny segments between
# threads, and the sleeps of the thread fuzzer at every lock and unlock of a mutex make a single query take minutes.
# The segmentation engines under test run in one thread, so the thread fuzzer adds no coverage here.
unset "${!THREAD_FUZZER_@}"

PREFIX="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Strings of varying length with the special characters of the formats at varying positions.
STRINGS="SELECT concat(repeat('a', number % 150), ['', '\\\\', '\"', '\r', ';', '\t', '\n', ','][1 + number % 8], repeat('b', number % 67), 'z') AS s, toString(number) AS n FROM numbers(3000)"

${CLICKHOUSE_LOCAL} --query "
    INSERT INTO FUNCTION file('${PREFIX}.txt', TSVRaw, 's String') SELECT replaceAll(replaceAll(s, '\n', ''), '\t', '') FROM (${STRINGS});
    INSERT INTO FUNCTION file('${PREFIX}.tsv', TSV, 's String, n String') ${STRINGS};
    INSERT INTO FUNCTION file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String') ${STRINGS};
    -- Long runs of short rows without special bytes, so that whole blocks are counted and segments end inside them.
    INSERT INTO FUNCTION file('${PREFIX}.plain', TSVRaw, 's String') SELECT repeat('p', number % 17) FROM numbers(5000);
    INSERT INTO FUNCTION file('${PREFIX}.tskv', TSKV, 's String') SELECT repeat('k', number % 17) FROM numbers(5000);
    INSERT INTO FUNCTION file('${PREFIX}.empty', TSVRaw, 's String') SELECT '' FROM numbers(0);
"
printf 'no;trailing;newline' >> "${PREFIX}.plain"

# All variants run in one process; they must give the result of the first one, read without parallel parsing.
function check()
{
    local file=$1 format=$2 structure=$3 extra=$4
    local query="SELECT count(), sum(cityHash64(*, _row_number)) FROM file('${PREFIX}.${file}', ${format}, '${structure}')"
    local queries="${query} SETTINGS input_format_parallel_parsing = 0 ${extra};"
    for chunk in 1 66 1000 65536; do
        for block in 1 3 7 65409; do
            queries+="${query} SETTINGS input_format_parallel_parsing = 1, max_threads = 4,
                min_chunk_bytes_for_parallel_parsing = ${chunk}, max_block_size = ${block} ${extra};"
        done
    done
    # A small read buffer, so that segments span several buffers.
    for chunk_and_block in "66 3" "1000 7" "1000 65409"; do
        read -r chunk block <<< "${chunk_and_block}"
        queries+="${query} SETTINGS input_format_parallel_parsing = 1, max_threads = 4, storage_file_read_method = 'pread',
            max_read_buffer_size = 200, min_chunk_bytes_for_parallel_parsing = ${chunk}, max_block_size = ${block} ${extra};"
    done
    echo "${format} ${file}: $(${CLICKHOUSE_LOCAL} --query "${queries}" 2>&1 | sort | uniq -c | sed 's/^ *//')"
}

check txt LineAsString 'line String' ''
check txt Regexp 's String' ", format_regexp = '(.*)', format_regexp_escaping_rule = 'Raw'"
check txt TSVRaw 's String' ''
check tsv TSV 's String, n String' ''
for format in LineAsString TSV TSVRaw; do
    check plain ${format} 's String' ''
done
check plain Regexp 's String' ", format_regexp = '(.*)', format_regexp_escaping_rule = 'Raw'"
check tskv TSKV 's String' ''
check empty TSV 's String' ''

# `WithNames` formats number the rows differently with and without parallel parsing, so only the data is compared for them.
${CLICKHOUSE_LOCAL} --query "
    SELECT count(), sum(cityHash64(*)) FROM file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String') SETTINGS input_format_parallel_parsing = 0;
    SELECT count(), sum(cityHash64(*)) FROM file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String')
        SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1, max_threads = 4;
    SELECT count(), sum(cityHash64(*)) FROM file('${PREFIX}.tsv_names', TSVWithNames, 's String, n String')
        SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 1000, max_threads = 4"

rm -f "${PREFIX}".*
