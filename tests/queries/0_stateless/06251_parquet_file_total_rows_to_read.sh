#!/usr/bin/env bash

# A read of Parquet files with `file()` or `url()` reports the rows of the row groups left after pruning as the total number
# of rows to read, so that the progress of the query is known. The total must not be too high, because it can't be lowered,
# and `max_rows_to_read` and `max_estimated_execution_time` check it: there is none if the reader may still skip rows, and
# with several files, it is reported once every file is opened. Whatever the order the files are opened in, the total ends
# equal to the rows read. A single file split between several streams knows the rows of all its parts, so without a filter
# it reports the total before reading.
# https://github.com/ClickHouse/ClickHouse/issues/132584

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "${DIR}"
mkdir -p "${DIR}/same" "${DIR}/dense_first" "${DIR}/ranges" "${DIR}/groups" "${DIR}/with_empty" "${DIR}/csv" "${DIR}/skip"
trap 'rm -rf "${DIR}"' EXIT

# One row group per file, unless the test asks for more.
WRITE_SETTINGS="output_format_parquet_row_group_size = 1000000, output_format_parquet_row_group_size_bytes = 1000000000"

# Six copies of one file.
${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" > "${DIR}/same/f_1.parquet"
for i in 2 3 4 5 6; do cp "${DIR}/same/f_1.parquet" "${DIR}/same/f_${i}.parquet"; done
for i in 1 2 3; do cp "${DIR}/same/f_1.parquet" "${DIR}/with_empty/f_${i}.parquet"; done
touch "${DIR}/with_empty/f_4.parquet"

# 10000 rows each: 4 files of one repeated value (about 20 rows per byte), then one of values that don't compress (about 0.1).
# Estimating the last file from the first four would give about 2.3 million rows.
for i in 1 2 3 4; do
    ${CLICKHOUSE_LOCAL} --query "SELECT toUInt64(0) AS x FROM numbers(10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" \
        > "${DIR}/dense_first/r_${i}.parquet"
done
${CLICKHOUSE_LOCAL} --query "SELECT cityHash64(number) AS x FROM numbers(10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" \
    > "${DIR}/dense_first/r_5.parquet"

# File `r_k` has `x` from `k * 10000` to `k * 10000 + 9999`, so that a filter on `x` can prune any of the files.
for i in 0 1 2 3 4 5; do
    ${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers($((i * 10000)), 10000) SETTINGS ${WRITE_SETTINGS} FORMAT Parquet" \
        > "${DIR}/ranges/r_${i}.parquet"
done

# 10 row groups of 1000 rows.
${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(10000)
    SETTINGS output_format_parquet_row_group_size = 1000, output_format_parquet_row_group_size_bytes = 1000000000, max_block_size = 1000
    FORMAT Parquet" > "${DIR}/groups/g.parquet"

# One row group of 100000 rows, with a page index of small pages, and 20 row groups of 1000 rows with Bloom filters.
${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(100000) SETTINGS ${WRITE_SETTINGS}, output_format_parquet_data_page_size = 4096
    FORMAT Parquet" > "${DIR}/skip/pages.parquet"
${CLICKHOUSE_LOCAL} --query "SELECT cityHash64(number) AS x FROM numbers(20000)
    SETTINGS output_format_parquet_row_group_size = 1000, output_format_parquet_row_group_size_bytes = 1000000000, max_block_size = 1000
    FORMAT Parquet" > "${DIR}/skip/bloom.parquet"

for i in 1 2; do ${CLICKHOUSE_LOCAL} --query "SELECT number AS x FROM numbers(10000) FORMAT CSV" > "${DIR}/csv/c_${i}.csv"; done

# `X-ClickHouse-Summary` has the progress of the whole query, sent after it finishes with `wait_end_of_query`.
# Filters must prune the row groups and files by statistics, and no cache may skip any or answer the query.
function rows()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1" \
        -d "$1 SETTINGS use_query_condition_cache = 0, use_query_cache = 0, input_format_parquet_filter_push_down = 1 $2" \
        | grep -i '^X-ClickHouse-Summary' | grep -oE '"(read_rows|total_rows_to_read)":"[0-9]+"' | paste -sd ' '
}

# Prints 1 if a progress header sent during the query had a total while at most `$2` rows were read.
function has_early_total()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null \
        "${CLICKHOUSE_URL}&wait_end_of_query=1&send_progress_in_http_headers=1&http_headers_progress_interval_ms=0" \
        -d "$1 SETTINGS use_query_condition_cache = 0, use_query_cache = 0 $3" \
        | grep -i '^X-ClickHouse-Progress' | grep '"total_rows_to_read"' \
        | sed -E 's/.*"read_rows":"([0-9]+)".*/\1/' | awk -v max_rows="$2" '$1 <= max_rows { found = 1 } END { print found + 0 }'
}

# The settings that let the reader skip rows after it has opened a file.
SKIP_SETTINGS=", input_format_parquet_page_filter_push_down = 1, input_format_parquet_bloom_filter_push_down = 1, use_top_k_dynamic_filtering = 1,
    query_plan_max_limit_for_top_k_optimization = 1000"

# Only the total: how many rows are read depends on what is skipped.
function total()
{
    rows "$1" "${SKIP_SETTINGS} $2" | grep -oE '"total_rows_to_read":"[0-9]+"'
}

PATH_IN_USER_FILES="${CLICKHOUSE_TEST_UNIQUE_NAME}"

echo "one file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/f_1.parquet')"
# With more than one thread, a file of several row groups is split between the streams, a few row groups each. The first
# stream reports the total, and may start late, so try a few times. Waiting for the last of the 8 parts (of 10 row groups
# of 1000 rows) to be opened would mean that more than 5000 rows are read first.
echo "one file read by two streams: the total is known early"
for _ in {1..10}; do
    early_total=$(has_early_total "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/groups/g.parquet')" 5000 ", max_threads = 2")
    [[ "$early_total" == 1 ]] && break
done
echo "$early_total"
echo "one file read by two streams: a LIMIT bounds the total"
for _ in {1..10}; do
    total=$(rows "SELECT x FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') LIMIT 5000" ", max_threads = 2, max_block_size = 1000" \
        | grep -oE '"total_rows_to_read":"[1-9][0-9]*"')
    [[ -n "$total" ]] && break
done
echo "$total"
echo "row groups pruned by statistics"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') WHERE x < 3000" ", max_threads = 1"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') WHERE x < 3000" ", max_threads = 4"
echo "several files"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/*.parquet')"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/*.parquet')" ", max_threads = 1"
rows "SELECT count() FROM file('${PATH_IN_USER_FILES}/same/*.parquet')"
echo "several files: no total before the last file"
has_early_total "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/same/*.parquet')" 50000 ", max_threads = 1"
# `numbers` checks `max_rows_to_read` against the total of the whole query, which must not be higher than the rows read.
echo "files that differ in rows per byte, joined to a source that checks max_rows_to_read"
rows "SELECT count() FROM numbers(1) AS n CROSS JOIN file('${PATH_IN_USER_FILES}/dense_first/r_{1,2,3,4,5}.parquet', Parquet, 'x UInt64') AS f" \
    ", max_threads = 1, max_rows_to_read = 60000, read_overflow_mode = 'throw', join_algorithm = 'hash', query_plan_join_swap_table = 'false'"
# A `LIMIT` that bounds the rows to read bounds the total too, as in `MergeTree`: `LIMIT 10` reads a row group or two of the
# 10 row groups of 1000 rows, so the total of 10000 would be above `max_rows_to_read`.
echo "a LIMIT, joined to a source that checks max_rows_to_read"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(1) AS n
    CROSS JOIN (SELECT x FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') LIMIT 10) AS f
    SETTINGS max_threads = 1, max_rows_to_read = 5000, read_overflow_mode = 'throw', join_algorithm = 'hash', query_plan_join_swap_table = 'false'"
echo "a filter that prunes all files but one"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x < 10000"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x < 10000" ", max_threads = 1"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x >= 50000" ", max_threads = 1"
echo "a filter that prunes one file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x < 50000" ", max_threads = 1"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/ranges/*.parquet') WHERE x >= 10000" ", max_threads = 1"
echo "a filter that can't skip rows keeps the total"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') WHERE x % 2 = 0" "${SKIP_SETTINGS}"
echo "the page index, a Bloom filter or TopN may still skip rows: no total"
total "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/skip/pages.parquet') WHERE x < 100"
total "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/skip/bloom.parquet') WHERE x = cityHash64(5)"
total "SELECT x FROM file('${PATH_IN_USER_FILES}/groups/g.parquet') ORDER BY x LIMIT 5"
# `numbers`, and the initiator of a remote query, check the limits against the total of the whole query.
echo "and the query passes the limits that it doesn't reach"
JOIN_SETTINGS="max_threads = 1, use_query_condition_cache = 0, input_format_parquet_filter_push_down = 1, read_overflow_mode = 'throw',
    join_algorithm = 'hash', query_plan_join_swap_table = 'false' ${SKIP_SETTINGS}"
PAGES="SELECT x FROM file('${PATH_IN_USER_FILES}/skip/pages.parquet') WHERE x < 100"
${CLICKHOUSE_CLIENT} --query "SELECT sum(x) FROM numbers(1) AS n CROSS JOIN (${PAGES}) AS f SETTINGS max_rows_to_read = 5000, ${JOIN_SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT sum(x) FROM numbers(1) AS n CROSS JOIN (${PAGES}) AS f
    SETTINGS max_estimated_execution_time = 0.1, timeout_before_checking_execution_speed = 0.001, timeout_overflow_mode = 'throw', ${JOIN_SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT sum(x) FROM remote('127.0.0.2', file('${PATH_IN_USER_FILES}/skip/pages.parquet')) WHERE x < 100
    SETTINGS max_rows_to_read = 5000, ${JOIN_SETTINGS}"
echo "an empty file"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/with_empty/*.parquet')" ", engine_file_skip_empty_files = 1"
# `url()` reads Parquet that the server writes for a query. `{0,10000,20000}` makes three URLs, with `x` from 0, 10000 and
# 20000, so that a filter on `x` can prune any of them. With parallel replicas, `url()` would be read as `urlCluster`, whose
# replicas don't know how many URLs there are, so they report no total.
QUERY_URL="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+x+FROM+numbers(10000)+FORMAT+Parquet"
QUERY_URLS="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+%2B+{0,10000,20000}+AS+x+FROM+numbers(10000)+FORMAT+Parquet"
URL_SETTINGS=", parallel_replicas_for_cluster_engines = 0"
echo "url(): one URL, row groups pruned by statistics"
rows "SELECT sum(x) FROM url('${QUERY_URL}&output_format_parquet_row_group_size=1000&max_block_size=1000', Parquet, 'x UInt64')
    WHERE x < 3000" ", max_threads = 1${URL_SETTINGS}"
echo "url(): the page index may still skip rows: no total"
total "SELECT sum(x) FROM url('${QUERY_URL}&output_format_parquet_data_page_size=4096', Parquet, 'x UInt64') WHERE x < 100" "${URL_SETTINGS}"
echo "url(): several URLs"
rows "SELECT sum(x) FROM url('${QUERY_URLS}', Parquet, 'x UInt64')" "${URL_SETTINGS}"
rows "SELECT sum(x) FROM url('${QUERY_URLS}', Parquet, 'x UInt64') WHERE x < 10000" "${URL_SETTINGS}"
rows "SELECT sum(x) FROM url('${QUERY_URLS}', Parquet, 'x UInt64') WHERE x >= 10000" ", max_threads = 1${URL_SETTINGS}"
echo "a format that doesn't know its rows: no total"
rows "SELECT sum(x) FROM file('${PATH_IN_USER_FILES}/csv/*.csv', CSV, 'x UInt64')"
