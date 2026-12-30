#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The ends of the rows of `CSV` and `TabSeparated` are found 64 bytes of the text at a time when the rows are counted
# and when the data is split into segments (see `06314_text_formats_rows_skipped_in_batches`). What a character
# means can depend on the previous one, which can be in the previous block of 64 bytes: a line feed after a carriage
# return or after a backslash, a carriage return after a line feed, a quote after a quote. A block with nothing but
# ordinary characters, delimiters and line feeds takes a shorter path, and it can follow or be inside any of these.
#
# So every case is written 70 times, with a first row that is one byte longer every time: the characters in question
# are at every position of a block, and on both sides of the boundary of two blocks. The rest of every text
# is regular rows. The files of a case have the same number of rows, whichever way they are counted, and the segments
# of parallel parsing have the 3 rows that they are limited to, or stay within the size that they are limited to.

NAME="${CLICKHOUSE_DATABASE}_06315"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"

FIRST="repeat('x', number)"
CSV_ROWS="arrayStringConcat(arrayMap(i -> 'yyyyyyyyyyyyyyyyyy,2\n', range(8)))"
TSV_ROWS="arrayStringConcat(arrayMap(i -> 'yyyyyyyyyyyyyyyyyy\t2\n', range(8)))"

# All the files are written by one query. The name of a file: the settings to read it with (usual, or with
# the empty lines at the end skipped), the case, the length of the text.
# Arguments: the settings, the name of the case, the extension of the files, the expression of the text.
WRITE_FILES=""
function add_files()
{
    WRITE_FILES+="
        INSERT INTO FUNCTION file('${NAME}_${1}_${2}_{_partition_id}.${3}', RawBLOB, 's String') PARTITION BY length(s)
        SELECT ${4} AS s FROM numbers(1, 70)
        SETTINGS engine_file_truncate_on_insert = 1;"
}

# `\r\n`, `\n\r` and (with `input_format_csv_allow_cr_end_of_line`) a carriage return alone as the end of the first row.
add_files usual crlf csv "concat(${FIRST}, ',1\r\n', ${CSV_ROWS})"
add_files usual lf_cr csv "concat(${FIRST}, ',1\n\r', ${CSV_ROWS})"
add_files usual cr csv "concat(${FIRST}, ',1\r', ${CSV_ROWS})"
# A line feed inside a quoted value; a quoted value with whole blocks inside it; a closing quote before a delimiter
# and before the end of the row; a quote written as two.
add_files usual quoted_lf csv "concat('\"', ${FIRST}, '\nzz\",1\n', ${CSV_ROWS})"
add_files usual quoted_blocks csv "concat('\"', ${FIRST}, repeat('q', 100), '\n', repeat('q', 100), '\",1\n', ${CSV_ROWS})"
add_files usual quote_last csv "concat('1,\"', ${FIRST}, '\"\n', ${CSV_ROWS})"
add_files usual quote_twice csv "concat('\"', ${FIRST}, '\"\"zz\",1\n', ${CSV_ROWS})"
# `\n\r` as the last bytes of the text: the line feed is, for one of the files, the last byte of the last whole block.
add_files usual last_lf_cr csv "concat(${FIRST}, ',1\n\r')"
# A row that only the reader of the format understands (a quoted value with a line feed after a space),
# after regular rows and with a quoted value with a line feed at its start: where the rows before it end.
add_files usual quote_after_space csv "concat(${FIRST}, ',1\n', ${CSV_ROWS}, '\"a\nb\", \"c\nd\"\n', ${CSV_ROWS})"
# An escaped line feed; `\r\n`; `\n\r` (its carriage return is a part of the next value for the reader, the rows are the same).
add_files usual escape tsv "concat(${FIRST}, '\\\\\nzz\t1\n', ${TSV_ROWS})"
add_files usual tsv_crlf tsv "concat(${FIRST}, '\t1\r\n', ${TSV_ROWS})"
add_files usual tsv_lf_cr tsv "concat(${FIRST}, '\t1\n\r', ${TSV_ROWS})"
# Empty lines at the end, which are not rows with the setting to skip them.
add_files trailing empty_lines csv "concat(${FIRST}, ',1\n', ${CSV_ROWS}, repeat('\n', 100))"
add_files trailing tsv_empty_lines tsv "concat(${FIRST}, '\t1\n', ${TSV_ROWS}, repeat('\n', 100))"

${CLICKHOUSE_CLIENT} --query "${WRITE_FILES}"

# With the two settings, the readers take a carriage return alone (`CSV`) and `\r\n` (`TabSeparated`) for the end of a row.
SETTINGS="input_format_csv_detect_header = 0, input_format_tsv_detect_header = 0, use_cache_for_count_from_files = 0, enable_parallel_replicas = 0, input_format_csv_allow_cr_end_of_line = 1, input_format_tsv_crlf_end_of_line = 1"
TRAILING="input_format_csv_skip_trailing_empty_lines = 1, input_format_tsv_skip_trailing_empty_lines = 1"

# Every fifth file, for the checks that take longer.
SAMPLE="toUInt32(splitByChar('.', splitByChar('_', _file)[-1])[1]) % 5 = 3"

# For every case: the number of files, the least and the most rows in a file.
# Arguments: the settings in the names of the files, the condition for the files, the settings of the query.
function rows_in_files()
{
    name="arrayStringConcat(arrayPopBack(splitByChar('_', substring(_file, position(_file, '_${1}_') + length('_${1}_')))), '_')"
    echo "
        SELECT name, count(), min(c), max(c) FROM
        (
            SELECT ${name} AS name, _file, count() AS c FROM file('${NAME}_${1}_*.csv', CSV, 'a String, b String') WHERE ${2} GROUP BY name, _file
            UNION ALL
            SELECT ${name} AS name, _file, count() AS c FROM file('${NAME}_${1}_*.tsv', TSV, 'a String, b String') WHERE ${2} GROUP BY name, _file
        )
        GROUP BY name ORDER BY name
        SETTINGS ${3}, ${SETTINGS}"
}

COUNT="optimize_count_from_files = 1, optimize_trivial_count_query = 1, input_format_parallel_parsing = 0"
PARSE="optimize_count_from_files = 0, input_format_parallel_parsing = 0"

echo "Counted: the case, the number of files, the least and the most rows in a file"
${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_usual" --query "$(rows_in_files usual 1 "${COUNT}")"
${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_trailing" --query "$(rows_in_files trailing 1 "${COUNT}, ${TRAILING}")"
echo "Parsed"
${CLICKHOUSE_CLIENT} --query "$(rows_in_files usual "${SAMPLE}" "${PARSE}")"
${CLICKHOUSE_CLIENT} --query "$(rows_in_files trailing "${SAMPLE}" "${PARSE}, ${TRAILING}")"

# A segment ends after three rows: two are skipped with the batch code if they are regular, and the code
# that finds one row at a time finds the third one. A row whose end is found in a wrong place changes
# the number of rows that the reader finds in a segment.
# (The segmentation does not take a carriage return alone for the end of a row, so there is nothing to check for it.)
echo "Parallel parsing: the case, the number of blocks, the least and the most rows in a block"
${CLICKHOUSE_CLIENT} --query "
    WITH arrayStringConcat(arrayPopBack(splitByChar('_', substring(_file, position(_file, '_usual_') + length('_usual_')))), '_') AS name
    SELECT name, count(), min(c), max(c) FROM
    (
        SELECT name, _file, blockNumber() AS n, count() AS c FROM file('${NAME}_usual_*.csv', CSV, 'a String, b String')
        WHERE ${SAMPLE} AND _file NOT LIKE '%\\_usual\\_cr\\_%'
        GROUP BY name, _file, n
        UNION ALL
        SELECT name, _file, blockNumber() AS n, count() AS c FROM file('${NAME}_usual_*.tsv', TSV, 'a String, b String')
        WHERE ${SAMPLE}
        GROUP BY name, _file, n
    )
    GROUP BY name ORDER BY name
    SETTINGS input_format_parallel_parsing = 1, max_threads = 1, max_parsing_threads = 2, max_block_size = 3,
        min_chunk_bytes_for_parallel_parsing = 1000000, optimize_count_from_files = 0, ${SETTINGS}"

# A segment ends with the row that makes it 100 bytes long (if it has three rows): the rows that are skipped
# with the batch code are the ones before it. The regular rows are 21 bytes long, so that is six rows
# at most, with a short first row.
echo "No block of parallel parsing has more rows than a segment of 100 bytes"
${CLICKHOUSE_CLIENT} --query "
    SELECT max(c) <= 6 FROM
    (
        SELECT _file, blockNumber() AS n, count() AS c FROM file('${NAME}_usual_crlf_*.csv', CSV, 'a String, b String')
        WHERE ${SAMPLE}
        GROUP BY _file, n
    )
    SETTINGS input_format_parallel_parsing = 1, max_threads = 1, max_parsing_threads = 2, max_block_size = 1000,
        min_chunk_bytes_for_parallel_parsing = 100, optimize_count_from_files = 0, ${SETTINGS}"

# The segments of `TabSeparated` exactly: the numbers of rows in the segments of a file, how many files have them,
# and the least and the most bytes in such a file. The lengths of the files are consecutive, so this is every file.
# All the files are read, so a limit that is off by one byte changes the numbers.
echo "TabSeparated, segments of 100 bytes: the case, the rows in the segments of a file, the number of files, the least and the most bytes in a file"
${CLICKHOUSE_CLIENT} --query "
    WITH arrayStringConcat(arrayPopBack(splitByChar('_', substring(_file, position(_file, '_usual_') + length('_usual_')))), '_') AS name,
        toUInt32(splitByChar('.', splitByChar('_', _file)[-1])[1]) AS bytes
    SELECT name, rows_in_segments, count(), min(bytes), max(bytes) FROM
    (
        SELECT name, _file, arrayMap(x -> x.2, arraySort(groupArray((n, c)))) AS rows_in_segments FROM
        (
            SELECT name, _file, blockNumber() AS n, count() AS c FROM file('${NAME}_usual_*.tsv', TSV, 'a String, b String')
            GROUP BY name, _file, n
        )
        GROUP BY name, _file
    )
    GROUP BY name, rows_in_segments ORDER BY name, rows_in_segments
    SETTINGS input_format_parallel_parsing = 1, max_threads = 1, max_parsing_threads = 2, max_block_size = 1000,
        min_chunk_bytes_for_parallel_parsing = 100, optimize_count_from_files = 0, ${SETTINGS}"

rm -f "${CLICKHOUSE_USER_FILES:?}/${NAME}"_*

# The rows were counted in batches: in every file of 11 of the 12 cases at least (the only row of a text is not).
# Not with the setting to skip the empty lines at the end.
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;

    WITH ProfileEvents['TextFormatRowsSkippedInBatches'] AS skipped
    SELECT
        replaceOne(query_id, '${QUERY_ID}_', '') AS query,
        multiIf(skipped = 0, 'no rows skipped in batches', skipped >= 11 * 70, 'rows skipped in batches', toString(skipped))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${QUERY_ID}\\_%'
    ORDER BY query;
"
