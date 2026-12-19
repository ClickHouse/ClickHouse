#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The ends of the rows of `CSV` and `TabSeparated` are found 64 bytes of the text at a time when the rows are counted
# and when `CSV` data is split into segments (see `06314_text_formats_rows_skipped_in_batches`). What a character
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

# Arguments: the name of the case, the extension of the files, the expression of the text.
function write_files()
{
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${NAME}_${1}_{_partition_id}.${2}', RawBLOB, 's String') PARTITION BY length(s)
        SELECT ${3} AS s FROM numbers(1, 70)
        SETTINGS engine_file_truncate_on_insert = 1"
}

# `\r\n`, `\n\r` and (with `input_format_csv_allow_cr_end_of_line`) a carriage return alone as the end of the first row.
write_files crlf csv "concat(${FIRST}, ',1\r\n', ${CSV_ROWS})"
write_files lf_cr csv "concat(${FIRST}, ',1\n\r', ${CSV_ROWS})"
write_files cr csv "concat(${FIRST}, ',1\r', ${CSV_ROWS})"
# A line feed inside a quoted value; a quoted value with whole blocks inside it; a closing quote before a delimiter
# and before the end of the row; a quote written as two.
write_files quoted_lf csv "concat('\"', ${FIRST}, '\nzz\",1\n', ${CSV_ROWS})"
write_files quoted_blocks csv "concat('\"', ${FIRST}, repeat('q', 100), '\n', repeat('q', 100), '\",1\n', ${CSV_ROWS})"
write_files quote_last csv "concat('1,\"', ${FIRST}, '\"\n', ${CSV_ROWS})"
write_files quote_twice csv "concat('\"', ${FIRST}, '\"\"zz\",1\n', ${CSV_ROWS})"
# `\n\r` as the last bytes of the text: the line feed is, for one of the files, the last byte of the last whole block.
write_files last_lf_cr csv "concat(${FIRST}, ',1\n\r')"
# A row that only the reader of the format understands (a quoted value with a line feed after a space),
# after regular rows and with a quoted value with a line feed at its start: where the rows before it end.
write_files quote_after_space csv "concat(${FIRST}, ',1\n', ${CSV_ROWS}, '\"a\nb\", \"c\nd\"\n', ${CSV_ROWS})"
# Empty lines at the end, which are not rows with the setting to skip them.
write_files empty_lines csv "concat(${FIRST}, ',1\n', ${CSV_ROWS}, repeat('\n', 100))"
write_files tsv_empty_lines tsv "concat(${FIRST}, '\t1\n', ${TSV_ROWS}, repeat('\n', 100))"
# An escaped line feed; `\r\n`; `\n\r` (its carriage return is a part of the next value for the reader, the rows are the same).
write_files escape tsv "concat(${FIRST}, '\\\\\nzz\t1\n', ${TSV_ROWS})"
write_files tsv_crlf tsv "concat(${FIRST}, '\t1\r\n', ${TSV_ROWS})"
write_files tsv_lf_cr tsv "concat(${FIRST}, '\t1\n\r', ${TSV_ROWS})"

# With the two settings, the readers take a carriage return alone (`CSV`) and `\r\n` (`TabSeparated`) for the end of a row.
SETTINGS="input_format_csv_detect_header = 0, input_format_tsv_detect_header = 0, use_cache_for_count_from_files = 0, enable_parallel_replicas = 0, input_format_csv_allow_cr_end_of_line = 1, input_format_tsv_crlf_end_of_line = 1"

for kind in crlf lf_cr cr quoted_lf quoted_blocks quote_last quote_twice last_lf_cr quote_after_space empty_lines escape tsv_crlf tsv_lf_cr tsv_empty_lines
do
    format="CSV"
    extension="csv"
    if [[ "$kind" == escape || "$kind" == tsv_* ]]; then format="TSV"; extension="tsv"; fi
    table="file('${NAME}_${kind}_*.${extension}', ${format}, 'a String, b String')"

    settings="${SETTINGS}"
    if [[ "$kind" == *empty_lines ]]
    then
        settings="${SETTINGS}, input_format_csv_skip_trailing_empty_lines = 1, input_format_tsv_skip_trailing_empty_lines = 1"
    fi

    echo "${kind}: the number of files, the least and the most rows in a file, counted and parsed"
    ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_${kind}" --query "
        SELECT count(), min(c), max(c) FROM (SELECT _file, count() AS c FROM ${table} GROUP BY _file)
        SETTINGS optimize_count_from_files = 1, optimize_trivial_count_query = 1, input_format_parallel_parsing = 0, ${settings}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), min(c), max(c) FROM (SELECT _file, count() AS c FROM ${table} GROUP BY _file)
        SETTINGS optimize_count_from_files = 0, input_format_parallel_parsing = 0, ${settings}"

    # (The segmentation does not take a carriage return alone for the end of a row, so there is nothing to check for it.)
    if [[ "$format" == "CSV" && "$kind" != "cr" ]]
    then
        # A segment ends after three rows: two are skipped with the batch code if they are regular, and the code
        # that finds one row at a time finds the third one. A row whose end is found in a wrong place changes
        # the number of rows that the reader finds in a segment.
        echo "${kind}: the number of blocks of parallel parsing, the least and the most rows in a block"
        ${CLICKHOUSE_CLIENT} --query "
            SELECT count(), min(c), max(c) FROM (SELECT _file, blockNumber() AS n, count() AS c FROM ${table} GROUP BY _file, n)
            SETTINGS input_format_parallel_parsing = 1, max_threads = 1, max_parsing_threads = 2, max_block_size = 3,
                min_chunk_bytes_for_parallel_parsing = 1000000, optimize_count_from_files = 0, ${settings}"

        # A segment ends with the row that makes it 100 bytes long (if it has three rows): the rows that are skipped
        # with the batch code are the ones before it. The regular rows are 21 bytes long, so that is six rows
        # at most, with a short first row.
        echo "${kind}: no block of parallel parsing has more rows than a segment of 100 bytes"
        ${CLICKHOUSE_CLIENT} --query "
            SELECT max(c) <= 6 FROM (SELECT _file, blockNumber() AS n, count() AS c FROM ${table} GROUP BY _file, n)
            SETTINGS input_format_parallel_parsing = 1, max_threads = 1, max_parsing_threads = 2, max_block_size = 1000,
                min_chunk_bytes_for_parallel_parsing = 100, optimize_count_from_files = 0, ${settings}"
    fi
done

rm -f "${CLICKHOUSE_USER_FILES:?}/${NAME}"_*

# The rows were counted in batches: at least the regular rows that follow the first one. Not the only row of a text,
# nor the rows of the texts read with the setting to skip the empty lines at the end.
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;

    WITH ProfileEvents['TextFormatRowsSkippedInBatches'] AS skipped
    SELECT
        replaceOne(query_id, '${QUERY_ID}_', '') AS query,
        multiIf(skipped = 0, 'no rows skipped in batches', skipped >= 70, 'rows skipped in batches', toString(skipped))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${QUERY_ID}\\_%'
    ORDER BY query;
"
