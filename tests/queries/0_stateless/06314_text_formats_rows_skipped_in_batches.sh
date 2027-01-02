#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The ends of the rows of `CSV` and `TabSeparated` are found many at a time, 64 bytes of the text in one step,
# in two places where the rows are not parsed: when the rows of a file are counted (`count` without columns),
# and when the data is split into segments for parallel parsing. Only the rows whose end every reader
# of the format finds in the same place are skipped like that; the rest is left to the reader of the format:
# - `regular`, `crlf`: quoted values with quotes, delimiters and line feeds inside; rows that end with `\n` or `\r\n`;
# - `lf_cr`: every row ends with `\n\r`, which is one end of a row, so no row is skipped that way;
# - `space_before_quote`: a quoted value with a line feed after a space, which only the reader of a field understands;
# - `escapes` (`TabSeparated`): a line feed after a backslash is a part of a value;
# - `backslashes` (`TSVRaw`): a line feed after a backslash is the end of a row;
# - `regular.tskv` (`TSKV`): the same values as in the other `regular` files.
# The number of rows must be the same as when the rows are parsed, and the result of parallel parsing
# the same as without it.

NAME="${CLICKHOUSE_DATABASE}_06314"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"

VALUES="['plain', 'with \"quotes\"', 'with, a comma', 'with a\nline feed', '', 'tab\there'][number % 6 + 1]"

${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${NAME}_regular.csv', CSV, 'x UInt64, s String, y UInt64')
    SELECT number, ${VALUES}, number * 3 FROM numbers(20000)
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAME}_crlf.csv', CSV, 'x UInt64, s String, y UInt64')
    SELECT number, ${VALUES}, number * 3 FROM numbers(20000)
    SETTINGS engine_file_truncate_on_insert = 1, output_format_csv_crlf_end_of_line = 1;

    INSERT INTO FUNCTION file('${NAME}_lf_cr.csv', RawBLOB, 'data String')
    SELECT arrayStringConcat(arrayMap(i -> concat(toString(i), ',\"text\",', toString(i * 3), '\n\r'), range(5000)))
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAME}_space_before_quote.csv', RawBLOB, 'data String')
    SELECT arrayStringConcat(arrayMap(i -> concat(toString(i), ', \"a\nb\",', toString(i * 3), '\n'), range(5000)))
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAME}_regular.tsv', TSV, 'x UInt64, s String, y UInt64')
    SELECT number, ${VALUES}, number * 3 FROM numbers(20000)
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAME}_escapes.tsv', RawBLOB, 'data String')
    SELECT arrayStringConcat(arrayMap(i -> concat(toString(i), '\t', if(i % 3 = 0, 'a\\\\\nb', 'a\\\\\\\\b'), '\t', toString(i * 3), '\n'), range(5000)))
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAME}_backslashes.raw', TSVRaw, 'x UInt64, y UInt64, s String')
    SELECT number, number * 3, if(number % 3 = 0, 'text\\\\', 'text') FROM numbers(20000)
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAME}_regular.tskv', TSKV, 'x UInt64, y UInt64, s String')
    SELECT number, number * 3, ${VALUES} FROM numbers(20000)
    SETTINGS engine_file_truncate_on_insert = 1;
"

# The rows are counted in the file itself, not taken from the cache of the numbers of rows.
# The rows skipped in batches are counted for the query itself, so it is not sent to replicas.
SETTINGS="input_format_csv_detect_header = 0, input_format_tsv_detect_header = 0, use_cache_for_count_from_files = 0, enable_parallel_replicas = 0"

for file in regular.csv crlf.csv lf_cr.csv space_before_quote.csv regular.tsv escapes.tsv
do
    format="CSV"
    if [[ "$file" == *.tsv ]]; then format="TSV"; fi
    table="file('${NAME}_${file}', ${format}, 'x UInt64, s String, y UInt64')"

    # Without `optimize_trivial_count_query` a column is read, and the rows are parsed.
    # Without parallel parsing, so that the rows can be skipped in batches only when they are counted.
    echo "${file}: the number of rows, counted and parsed"
    ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_count_${file}" --query "
        SELECT count() FROM ${table}
        SETTINGS optimize_count_from_files = 1, optimize_trivial_count_query = 1, input_format_parallel_parsing = 0, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM ${table} SETTINGS optimize_count_from_files = 0, ${SETTINGS}"

    # The segments are small, so that there are many of them.
    echo "${file}: with and without parallel parsing"
    ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_parallel_${file}" --query "
        SELECT count(), sum(cityHash64(*)) FROM ${table}
        SETTINGS input_format_parallel_parsing = 1, max_threads = 4, max_parsing_threads = 4, min_chunk_bytes_for_parallel_parsing = 10000, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(cityHash64(*)) FROM ${table}
        SETTINGS input_format_parallel_parsing = 0, ${SETTINGS}"
done

# `TSVRaw` and `TSKV` are split by the same code. In `TSVRaw` a backslash does not escape the line feed after it.
for file_and_format in "backslashes.raw TSVRaw" "regular.tskv TSKV"
do
    read -r file format <<< "${file_and_format}"
    table="file('${NAME}_${file}', ${format}, 'x UInt64, y UInt64, s String')"

    echo "${file}: with and without parallel parsing"
    ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_parallel_${file}" --query "
        SELECT count(), sum(cityHash64(*)) FROM ${table}
        SETTINGS input_format_parallel_parsing = 1, max_threads = 4, max_parsing_threads = 4, min_chunk_bytes_for_parallel_parsing = 10000, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(cityHash64(*)) FROM ${table}
        SETTINGS input_format_parallel_parsing = 0, ${SETTINGS}"
done

rm -f "${CLICKHOUSE_USER_FILES:?}/${NAME}"_*

# What part of the rows was skipped in batches: the last rows of every segment and of every buffer are not.
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;

    WITH
        ProfileEvents['TextFormatRowsSkippedInBatches'] AS skipped,
        if(query_id LIKE '%lf\\_cr%' OR query_id LIKE '%space\\_before\\_quote%' OR query_id LIKE '%escapes%', 5000, 20000) AS rows
    SELECT
        replaceOne(query_id, '${QUERY_ID}_', '') AS query,
        multiIf(skipped = 0, 'no rows skipped in batches', skipped > 0.8 * rows, 'most rows skipped in batches', concat(toString(skipped), ' of ', toString(rows)))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${QUERY_ID}\\_%'
    ORDER BY query;
"
