#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3.

# A read of Parquet files with `s3()` reports the rows of the row groups left after pruning as the total number of rows to
# read, unless the reader may still skip some of them. The objects are listed while they are read, so the total is reported
# once the listing has ended and every object is opened. A single object split between several streams knows the rows of all
# its parts, so without a filter it reports the total before reading. The same for `file()` and `url()`:
# 06251_parquet_file_total_rows_to_read.
# https://github.com/ClickHouse/ClickHouse/issues/132584

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
WRITE_SETTINGS="s3_truncate_on_insert = 1, output_format_parquet_row_group_size_bytes = 1000000000, max_insert_threads = 1"

# Six objects of one row group: `r_k` has `x` from `k * 10000` to `k * 10000 + 9999`, so that a filter can prune any of them.
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/ranges/r_{_partition_id}.parquet', format = Parquet, structure = 'x UInt64')
    PARTITION BY intDiv(x, 10000) SELECT number FROM numbers(60000) SETTINGS ${WRITE_SETTINGS}, output_format_parquet_row_group_size = 1000000"
# 10 row groups of 1000 rows.
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/groups/g.parquet', format = Parquet, structure = 'x UInt64')
    SELECT number FROM numbers(10000) SETTINGS ${WRITE_SETTINGS}, output_format_parquet_row_group_size = 1000, max_block_size = 1000"
# More than 8 MiB, the smallest object that is split between the streams.
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/big/b.parquet', format = Parquet, structure = 'x UInt64')
    SELECT cityHash64(number) FROM numbers(1200000) SETTINGS ${WRITE_SETTINGS}, output_format_parquet_row_group_size = 50000, max_block_size = 50000"
# One row group of 100000 rows, with a page index of small pages.
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/pages/p.parquet', format = Parquet, structure = 'x UInt64')
    SELECT number FROM numbers(100000) SETTINGS ${WRITE_SETTINGS}, output_format_parquet_row_group_size = 1000000,
        output_format_parquet_data_page_size = 4096, output_format_parquet_write_page_index = 1, output_format_parquet_batch_size = 1024"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3(s3_conn, filename = '${DIR}/csv/c_{_partition_id}.csv', format = CSV, structure = 'x UInt64')
    PARTITION BY x % 2 SELECT number FROM numbers(20000) SETTINGS ${WRITE_SETTINGS}"

# With parallel replicas, `s3()` would be read as `s3Cluster`, whose replicas each read a part of the objects and report no total.
SETTINGS="use_query_condition_cache = 0, use_query_cache = 0, input_format_parquet_filter_push_down = 1, parallel_replicas_for_cluster_engines = 0"

function rows()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1" -d "$1 SETTINGS ${SETTINGS} $2" \
        | grep -i '^X-ClickHouse-Summary' | grep -oE '"(read_rows|total_rows_to_read)":"[0-9]+"' | paste -sd ' '
}

# Prints 1 if a progress header sent during the query had a total while at most `$2` rows were read.
function has_early_total()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null \
        "${CLICKHOUSE_URL}&wait_end_of_query=1&send_progress_in_http_headers=1&http_headers_progress_interval_ms=0" \
        -d "$1 SETTINGS ${SETTINGS} $3" \
        | grep -i '^X-ClickHouse-Progress' | grep -E '"total_rows_to_read":"[1-9]' \
        | sed -E 's/.*"read_rows":"([0-9]+)".*/\1/' | awk -v max_rows="$2" '$1 <= max_rows { found = 1 } END { print found + 0 }'
}

RANGES="s3(s3_conn, filename = '${DIR}/ranges/*.parquet', format = Parquet, structure = 'x UInt64')"
GROUPS_OBJECT="s3(s3_conn, filename = '${DIR}/groups/g.parquet', format = Parquet, structure = 'x UInt64')"
PAGES="s3(s3_conn, filename = '${DIR}/pages/p.parquet', format = Parquet, structure = 'x UInt64')"
BIG="s3(s3_conn, filename = '${DIR}/big/b.parquet', format = Parquet, structure = 'x UInt64')"

echo "one object, and row groups pruned by statistics"
rows "SELECT sum(x) FROM ${GROUPS_OBJECT}"
rows "SELECT sum(x) FROM ${GROUPS_OBJECT} WHERE x < 3000"
echo "several objects"
rows "SELECT sum(x) FROM ${RANGES}"
rows "SELECT sum(x) FROM ${RANGES}" ", max_threads = 1"
echo "several objects, listed two per page"
rows "SELECT sum(x) FROM ${RANGES}" ", s3_list_object_keys_size = 2"
rows "SELECT sum(x) FROM ${RANGES}" ", s3_list_object_keys_size = 2, max_threads = 1"
echo "no total before the last object"
has_early_total "SELECT sum(x) FROM ${RANGES}" 40000 ", max_threads = 1, s3_list_object_keys_size = 2"
echo "count(), then from the cache"
rows "SELECT count() FROM ${RANGES}"
rows "SELECT count() FROM ${RANGES}"
echo "filters that prune the first or the last objects"
rows "SELECT sum(x) FROM ${RANGES} WHERE x < 10000" ", max_threads = 1"
rows "SELECT sum(x) FROM ${RANGES} WHERE x >= 10000"
rows "SELECT sum(x) FROM ${RANGES} WHERE _file IN ('r_1.parquet', 'r_4.parquet')"
echo "a filter that can't skip rows keeps the total"
rows "SELECT sum(x) FROM ${GROUPS_OBJECT} WHERE x % 2 = 0"
echo "the page index may still skip rows: no total, and the query passes a limit that it doesn't reach"
rows "SELECT sum(x) FROM ${PAGES} WHERE x < 100" ", input_format_parquet_page_filter_push_down = 1" | grep -oE '"total_rows_to_read":"[0-9]+"'
LIMIT_SETTINGS="${SETTINGS}, input_format_parquet_page_filter_push_down = 1, max_threads = 1, max_rows_to_read = 5000, read_overflow_mode = 'throw',
    join_algorithm = 'hash', query_plan_join_swap_table = 'false'"
# `numbers`, and the initiator of a remote query, check the limit against the total of the whole query.
${CLICKHOUSE_CLIENT} --query "SELECT sum(x) FROM numbers(1) AS n CROSS JOIN (SELECT x FROM ${PAGES} WHERE x < 100) AS f SETTINGS ${LIMIT_SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT sum(x) FROM remote('127.0.0.2', ${PAGES}) WHERE x < 100 SETTINGS ${LIMIT_SETTINGS}"
echo "an object split between the streams: the total is known early"
for _ in {1..5}; do
    early_total=$(has_early_total "SELECT sum(x) FROM ${BIG}" 400000 ", max_threads = 2")
    [[ "$early_total" == 1 ]] && break
done
echo "$early_total"
rows "SELECT sum(x) FROM ${BIG}" ", max_threads = 2"
# `numbers` checks `max_rows_to_read` against the total of the whole query, so a `LIMIT` must bound the total.
echo "a LIMIT, joined to a source that checks max_rows_to_read"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(1) AS n CROSS JOIN (SELECT x FROM ${GROUPS_OBJECT} LIMIT 10) AS f
    SETTINGS max_threads = 1, max_rows_to_read = 5000, read_overflow_mode = 'throw', join_algorithm = 'hash', query_plan_join_swap_table = 'false',
        parallel_replicas_for_cluster_engines = 0"
echo "a format that doesn't know its rows: no total"
rows "SELECT sum(x) FROM s3(s3_conn, filename = '${DIR}/csv/*.csv', format = CSV, structure = 'x UInt64')"
