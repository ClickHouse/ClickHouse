#!/usr/bin/env bash

# A read of Parquet files with `file()` or `url()` reports the rows of the row groups left after pruning as the total number
# of rows to read, so that the progress of the query is known. With several files and no filter, the files not opened yet are
# estimated from their size, while the files opened so far agree on their rows per byte. A total can't be lowered, so an
# estimate that is too high would stay: with a filter, which may prune some files and not others, the total waits for the
# last file, and so it does for URLs, whose sizes are known only once they are opened. Whatever the order the files are
# opened in, the total ends equal to the rows read.
# https://github.com/ClickHouse/ClickHouse/issues/132584

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "${DIR}"
mkdir -p "${DIR}/same" "${DIR}/mixed" "${DIR}/ranges" "${DIR}/groups" "${DIR}/with_empty" "${DIR}/csv"
trap 'rm -rf "${DIR}"' EXIT

# One row group per file, unless the test asks for more.
WRITE_SETTINGS="output_format_parquet_row_group_size = 1000000, output_format_parquet_row_group_size_bytes = 1000000000"

# Files with the same bytes, so that the estimate from the first files is exact.
${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" > "${DIR}/same/f_1.parquet"
for i in 2 3 4 5 6; do cp "${DIR}/same/f_1.parquet" "${DIR}/same/f_${i}.parquet"; done
for i in 1 2 3; do cp "${DIR}/same/f_1.parquet" "${DIR}/with_empty/f_${i}.parquet"; done
touch "${DIR}/with_empty/f_4.parquet"

# Files that disagree on rows per byte: 3 files of one repeated value and 3 of values that don't compress, 10000 rows each.
# Any 4 of them include both kinds, so the estimate never starts.
for i in 1 2 3; do
    ${CLICKHOUSE_LOCAL} --query "SELECT toUInt64(0) AS x FROM numbers(10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" \
        > "${DIR}/mixed/a_${i}.parquet"
    ${CLICKHOUSE_LOCAL} --query "SELECT cityHash64(number, ${i}) AS x FROM numbers(10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" \
        > "${DIR}/mixed/b_${i}.parquet"
done

# File `r_k` has `x` from `k * 10000` to `k * 10000 + 9999`, so that a filter on `x` can prune any of the files.
for i in 0 1 2 3 4 5; do
    ${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers($((i * 10000)), 10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" \
        > "${DIR}/ranges/r_${i}.parquet"
done

# 10 row groups of 1000 rows.
${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(10000)
    SETTINGS output_format_parquet_row_group_size = 1000, output_format_parquet_row_group_size_bytes = 1000000000, max_block_size = 1000
    FORMAT Parquet" > "${DIR}/groups/g.parquet"

for i in 1 2; do ${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(10000) FORMAT CSV" > "${DIR}/csv/c_${i}.csv"; done

# `X-ClickHouse-Summary` has the progress of the whole query, sent after it finishes with `wait_end_of_query`.
# Filters must prune the row groups and files by statistics, and no cache may skip any or answer the query.
function rows()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1" \
        -d "$1 SETTINGS use_query_condition_cache = 0, use_query_cache = 0, input_format_parquet_filter_push_down = 1 $2" \
        | grep -i '^X-ClickHouse-Summary' | grep -oE '"(read_rows|total_rows_to_read)":"[0-9]+"' | paste -sd ' '
}

# Prints 1 if a progress header sent during a read of 6 files of 10000 rows, in one stream, had a total while at most
# 50000 rows were read, that is, before the last file was opened.
function total_before_last_file()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null \
        "${CLICKHOUSE_URL}&wait_end_of_query=1&send_progress_in_http_headers=1&http_headers_progress_interval_ms=0" \
        -d "$1 SETTINGS use_query_condition_cache = 0, use_query_cache = 0, max_threads = 1" \
        | grep -i '^X-ClickHouse-Progress' | grep '"total_rows_to_read"' \
        | sed -E 's/.*"read_rows":"([0-9]+)".*/\1/' | awk '$1 <= 50000 { found = 1 } END { print found + 0 }'
}

PATH_IN_USER_FILES="${CLICKHOUSE_TEST_UNIQUE_NAME}"

# With more than one thread, a single file is read by several streams, a few row groups each.
echo "one file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/f_1.parquet')"
echo "row groups pruned by statistics"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') WHERE x < 3000" ", max_threads = 1"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') WHERE x < 3000" ", max_threads = 4"
echo "files that look alike"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/*.parquet')"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/*.parquet')" ", max_threads = 1"
rows "SELECT count() FROM file('${PATH_IN_USER_FILES}/same/*.parquet')"
echo "files that look alike: the total is known before the last file"
total_before_last_file "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/*.parquet')"
echo "files that disagree on rows per byte: the total waits for the last file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/mixed/*.parquet')"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/mixed/*.parquet')" ", max_threads = 1"
total_before_last_file "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/mixed/*.parquet')"
echo "a filter that prunes all files but one"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x < 10000"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x < 10000" ", max_threads = 1"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x >= 50000" ", max_threads = 1"
echo "a filter that prunes one file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x < 50000" ", max_threads = 1"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x >= 10000" ", max_threads = 1"
echo "an empty file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/with_empty/*.parquet')" ", engine_file_skip_empty_files = 1"
# `url()` reads Parquet that the server writes for a query. `{0,10000,20000}` makes three URLs, with `x` from 0, 10000 and
# 20000, so that a filter on `x` can prune any of them.
QUERY_URL="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+x+FROM+numbers(10000)+FORMAT+Parquet"
QUERY_URLS="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+%2B+{0,10000,20000}+AS+x+FROM+numbers(10000)+FORMAT+Parquet"
echo "url(): one URL, row groups pruned by statistics"
rows "SELECT sum(x) FROM url('${QUERY_URL}&output_format_parquet_row_group_size=1000&max_block_size=1000', Parquet, 'x UInt64')
    WHERE x < 3000" ", max_threads = 1"
echo "url(): several URLs"
rows "SELECT sum(x) FROM url('${QUERY_URLS}', Parquet, 'x UInt64')"
rows "SELECT sum(x) FROM url('${QUERY_URLS}', Parquet, 'x UInt64') WHERE x < 10000"
rows "SELECT sum(x) FROM url('${QUERY_URLS}', Parquet, 'x UInt64') WHERE x >= 10000" ", max_threads = 1"
echo "a format that doesn't know its rows: no total"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/csv/*.csv', CSV, 'x UInt64')"
