#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `"` inside an unquoted CSV field is a literal character, so the parallel parsing segmenter
# must not treat it as the start of a quoted field and split a later multi-line quoted field.

unique_name=${CLICKHOUSE_TEST_UNIQUE_NAME}
tmp_dir=${USER_FILES_PATH}/${unique_name}
mkdir -p "${tmp_dir}"
rm -rf "${tmp_dir:?}"/*

printf '12" pizza\n"x\ny\nz\nw"\n' > "${tmp_dir}/literal.csv"
printf 'a,"x\ny\nz\nw"\nb,"p\nq\nr\ns"\n' > "${tmp_dir}/quoted_after_delimiter.csv"
printf 'a, "x\ny\nz\nw"\n' > "${tmp_dir}/quoted_after_space.csv"

SETTINGS="input_format_csv_detect_header = 0, use_cache_for_count_from_files = 0, min_chunk_bytes_for_parallel_parsing = 1, max_threads = 2, max_parsing_threads = 2"

for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'literal', ${parallel}, s FROM file('${unique_name}/literal.csv', 'CSV', 's String') ORDER BY s SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'after_delimiter', ${parallel}, a, b FROM file('${unique_name}/quoted_after_delimiter.csv', 'CSV', 'a String, b String') ORDER BY a SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'after_space', ${parallel}, a, b FROM file('${unique_name}/quoted_after_space.csv', 'CSV', 'a String, b String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
done

# `count()` skips rows without parsing them (CSVFormatReader::skipRow), which has its own quote tracking.
for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_literal', ${parallel}, count() FROM file('${unique_name}/literal.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_after_delimiter', ${parallel}, count() FROM file('${unique_name}/quoted_after_delimiter.csv', 'CSV', 'a String, b String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_after_space', ${parallel}, count() FROM file('${unique_name}/quoted_after_space.csv', 'CSV', 'a String, b String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
done


# Spaces before a quoted field are skipped by the parser for non-string columns even with trimming disabled,
# and a field may start with a single quote when `format_csv_allow_single_quotes` is enabled.
printf ' "[1,\n2,\n3,\n4]"\n' > "${tmp_dir}/array_after_space.csv"
printf "'\"x\ny\nz\nw\"'\n" > "${tmp_dir}/single_quoted.csv"
ARR_SETTINGS="input_format_csv_trim_whitespaces = 0, use_cache_for_count_from_files = 0, ${SETTINGS}"
SQ_SETTINGS="format_csv_allow_single_quotes = 1, use_cache_for_count_from_files = 0, ${SETTINGS}"

for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'array_after_space', ${parallel}, s FROM file('${unique_name}/array_after_space.csv', 'CSV', 's Array(UInt8)') SETTINGS input_format_parallel_parsing = ${parallel}, ${ARR_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'single_quoted', ${parallel}, s FROM file('${unique_name}/single_quoted.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_array_after_space', ${parallel}, count() FROM file('${unique_name}/array_after_space.csv', 'CSV', 's Array(UInt8)') SETTINGS input_format_parallel_parsing = ${parallel}, ${ARR_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_single_quoted', ${parallel}, count() FROM file('${unique_name}/single_quoted.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
done

# A BOM before the first field, a double quote inside a single-quoted field preceded by text,
# and tuple elements separated by vertical tab / form feed whitespace.
printf '\xEF\xBB\xBF"[1,\n2,\n3,\n4]"\n' > "${tmp_dir}/bom_array.csv"
printf "'a\"x\ny\nz\nw\"'\n" > "${tmp_dir}/single_quoted_text.csv"
printf '1,\v"x\ny\nz\nw"\n' > "${tmp_dir}/tuple_vt.csv"
printf '1,\f"x\ny\nz\nw"\n' > "${tmp_dir}/tuple_ff.csv"

for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'bom_array', ${parallel}, s FROM file('${unique_name}/bom_array.csv', 'CSV', 's Array(UInt8)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_bom_array', ${parallel}, count() FROM file('${unique_name}/bom_array.csv', 'CSV', 's Array(UInt8)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'single_quoted_text', ${parallel}, s FROM file('${unique_name}/single_quoted_text.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_single_quoted_text', ${parallel}, count() FROM file('${unique_name}/single_quoted_text.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'tuple_vt', ${parallel}, s FROM file('${unique_name}/tuple_vt.csv', 'CSV', 's Tuple(Int32, String)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_tuple_vt', ${parallel}, count() FROM file('${unique_name}/tuple_vt.csv', 'CSV', 's Tuple(Int32, String)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'tuple_ff', ${parallel}, s FROM file('${unique_name}/tuple_ff.csv', 'CSV', 's Tuple(Int32, String)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_tuple_ff', ${parallel}, count() FROM file('${unique_name}/tuple_ff.csv', 'CSV', 's Tuple(Int32, String)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
done

# A bare `\r` between tuple elements is whitespace for the tuple deserializer, BOM-like bytes inside a field
# must not be treated as a BOM after a buffer refill, and an apostrophe after whitespace is a literal in a String column.
printf '1,\r"x\ny\nz\nw"\n' > "${tmp_dir}/tuple_cr.csv"
printf "aaaa\xEF\xBB\xBF'x\nb\nc\nd\n" > "${tmp_dir}/mid_bom.csv"
printf " 'x\nb\nc\nd\n" > "${tmp_dir}/space_apostrophe.csv"
printf "\v'x\nb\nc\nd\n" > "${tmp_dir}/vt_apostrophe.csv"

for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'tuple_cr', ${parallel}, s FROM file('${unique_name}/tuple_cr.csv', 'CSV', 's Tuple(Int32, String)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_tuple_cr', ${parallel}, count() FROM file('${unique_name}/tuple_cr.csv', 'CSV', 's Tuple(Int32, String)') SETTINGS input_format_parallel_parsing = ${parallel}, ${SETTINGS}"
    for buf in 4 1048576
    do
        ${CLICKHOUSE_CLIENT} -q "SELECT 'count_mid_bom', ${parallel}, ${buf}, count() FROM file('${unique_name}/mid_bom.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SQ_SETTINGS}"
    done
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_space_apostrophe', ${parallel}, count() FROM file('${unique_name}/space_apostrophe.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, input_format_csv_trim_whitespaces = 0, ${SQ_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'rows_space_apostrophe', ${parallel}, count() FROM (SELECT s FROM file('${unique_name}/space_apostrophe.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, input_format_csv_trim_whitespaces = 0, ${SQ_SETTINGS})"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_vt_apostrophe', ${parallel}, count() FROM file('${unique_name}/vt_apostrophe.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'rows_vt_apostrophe', ${parallel}, count() FROM (SELECT s FROM file('${unique_name}/vt_apostrophe.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS})"
done

# An apostrophe that really opens a single-quoted field after skipped whitespace (default trimming),
# and an initial BOM that is String data (not a skipped prefix) before an apostrophe.
printf " 'a\"x\ny\nz\nw\"'\n" > "${tmp_dir}/ws_single_quote.csv"
printf "\xEF\xBB\xBF'x\nb\nc\nd\n" > "${tmp_dir}/bom_string.csv"

for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'ws_single_quote', ${parallel}, s FROM file('${unique_name}/ws_single_quote.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_ws_single_quote', ${parallel}, count() FROM file('${unique_name}/ws_single_quote.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS}"
    for buf in 4 1048576
    do
        ${CLICKHOUSE_CLIENT} -q "SELECT 'count_bom_string', ${parallel}, ${buf}, count() FROM file('${unique_name}/bom_string.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SQ_SETTINGS}"
        ${CLICKHOUSE_CLIENT} -q "SELECT 'rows_bom_string', ${parallel}, ${buf}, count() FROM (SELECT s FROM file('${unique_name}/bom_string.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SQ_SETTINGS})"
    done
done

# An initial BOM that a small read buffer splits across spans must still be recognized as a skipped prefix,
# so that the following quote opens a multi-line header or Array field.
printf '\xEF\xBB\xBF"a\nb\nc\nd"\nvalue\n' > "${tmp_dir}/bom_header.csv"

for buf in 1 2 3 1048576
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'bom_header', 1, ${buf}, s FROM file('${unique_name}/bom_header.csv', 'CSVWithNames', 's String') ORDER BY s SETTINGS input_format_parallel_parsing = 1, input_format_with_names_use_header = 0, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'bom_array_buf', 1, ${buf}, s FROM file('${unique_name}/bom_array.csv', 'CSV', 's Array(UInt8)') SETTINGS input_format_parallel_parsing = 1, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SETTINGS}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_bom_array_buf', 1, ${buf}, count() FROM file('${unique_name}/bom_array.csv', 'CSV', 's Array(UInt8)') SETTINGS input_format_parallel_parsing = 1, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SETTINGS}"
done

# For `WithNames` formats the BOM is always skipped, so a single-quoted multi-line header after it must stay intact.
printf "\xEF\xBB\xBF'a\"b\nc\nd\ne\"'\nvalue\n" > "${tmp_dir}/bom_single_header.csv"

for buf in 1 2 1048576
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'bom_single_header', 1, ${buf}, s FROM file('${unique_name}/bom_single_header.csv', 'CSVWithNames', 's String') ORDER BY s SETTINGS input_format_parallel_parsing = 1, input_format_with_names_use_header = 0, storage_file_read_method = 'pread', max_read_buffer_size = ${buf}, ${SQ_SETTINGS}"
done

# With header auto-detection the BOM is skipped even if the first row is data.
printf "\xEF\xBB\xBF'a\"b\nc\nd\ne\"'\n" > "${tmp_dir}/bom_autodetect.csv"

for parallel in 0 1
do
    ${CLICKHOUSE_CLIENT} -q "SELECT 'bom_autodetect', ${parallel}, s FROM file('${unique_name}/bom_autodetect.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS/detect_header = 0/detect_header = 1}"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'count_bom_autodetect', ${parallel}, count() FROM file('${unique_name}/bom_autodetect.csv', 'CSV', 's String') SETTINGS input_format_parallel_parsing = ${parallel}, ${SQ_SETTINGS/detect_header = 0/detect_header = 1}"
done

rm -rf "${tmp_dir:?}"
