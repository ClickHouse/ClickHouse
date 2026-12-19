#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The rows of `CSV` are read in batches (the setting `input_format_text_batch_parsing`), and a batch ends
# before a row with a value that cannot be converted: the reader of rows reads that row, and reports the error,
# which `input_format_allow_errors_num` allows here. How the batches go on after such rows:
# - `number`: a value of a number that is followed by other characters ends a batch without an exception. The next batches
#   are of about as many rows as there are between such values, so most of the rows are read in batches.
# - `date_frequent`: a value that is not a date is an exception of the reader of the field, in the batch and then again
#   in the reader of rows. The batches between such values, ten rows apart, read too little to pay for an exception,
#   so more and more rows are read one by one between the batches, and most of the exceptions are thrown once.
# - `date_rare`: such values are far apart, and the rows between them are read in batches.
#
# The files are small, of one format (`TabSeparated` has the same reader of batches), and are read only with the setting on
# (the test `06178_text_formats_batch_parsing_edge_cases` compares the results with and without it), so the test throws
# about forty exceptions. With AddressSanitizer, a thread that has caught thousands of exceptions runs everything several
# times slower afterwards (the frames that an exception unwinds stay in the fake stack of the thread), and a flaky check
# runs a test many times on one server.

NAME="${CLICKHOUSE_DATABASE}_06251"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"

# The format reads from the buffer of the file itself, without parallel parsing.
# The rows parsed in batches are counted for the query itself, so it is not sent to replicas.
SETTINGS="input_format_allow_errors_num = 1000000, input_format_allow_errors_ratio = 1, input_format_parallel_parsing = 0, enable_parallel_replicas = 0"

for case in number date_frequent date_rare
do
    case "$case" in
        number)
            type="UInt64"; rows=500; every=50
            value="toString(number * 3)"; malformed="concat('x', toString(number))"; result="sum(v)" ;;
        date_frequent)
            type="Date"; rows=150; every=10
            value="toString(toDate('2020-01-01') + number % 1000)"; malformed="'xx'"; result="sum(toUInt16(v))" ;;
        date_rare)
            type="Date"; rows=1000; every=500
            value="toString(toDate('2020-01-01') + number % 1000)"; malformed="'xx'"; result="sum(toUInt16(v))" ;;
    esac

    file="${NAME}_${case}.csv"
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${file}', TSVRaw, 'line String')
        SELECT concat(toString(number), ',', if(number % ${every} = 7, ${malformed}, ${value})) FROM numbers(${rows})
        SETTINGS engine_file_truncate_on_insert = 1"

    echo "${case}"
    ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_${case}" --query "
        SELECT count(), sum(a), ${result} FROM file('${file}', CSV, 'a UInt64, v ${type}')
        SETTINGS input_format_text_batch_parsing = 1, ${SETTINGS}"
done

rm -f "${CLICKHOUSE_USER_FILES:?}/${NAME}"_*

${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;

    -- The rows that were read are the rows without errors.
    WITH ProfileEvents['TextFormatRowsParsedInBatches'] AS rows_in_batches
    SELECT
        replaceOne(query_id, '${QUERY_ID}_', '') AS query,
        multiIf(
            rows_in_batches < 0.5 * read_rows, 'less than a half of the rows in batches',
            rows_in_batches > 0.75 * read_rows, 'most rows in batches',
            concat(toString(rows_in_batches), ' of ', toString(read_rows)))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${QUERY_ID}\\_%'
    ORDER BY query;
"
