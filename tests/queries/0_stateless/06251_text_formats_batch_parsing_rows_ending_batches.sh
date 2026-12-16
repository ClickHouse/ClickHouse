#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The rows of `CSV` and `TabSeparated` are read in batches (the setting `input_format_text_batch_parsing`), and a batch ends
# before a row with a value that cannot be converted: the reader of rows reads that row, and reports the error,
# which `input_format_allow_errors_num` allows here. How the batches go on after such rows:
# - `number`: a value of a number that is followed by other characters ends a batch without an exception. The next batches
#   are of about as many rows as there are between such values, so most of the rows are read in batches.
# - `date_frequent`: a value that is not a date is an exception of the reader of the field, in the batch and then again
#   in the reader of rows. The batches between such values, ten rows apart, read too little to pay for an exception,
#   so most of the rows are read one by one, and most of the exceptions are thrown once.
# - `date_rare`: such values are far apart, and the rows between them are read in batches.
#
# The files are small, and the whole test throws a few hundred exceptions. With AddressSanitizer, a thread that has caught
# tens of thousands of exceptions runs everything several times slower afterwards (the frames that an exception unwinds
# stay in the fake stack of the thread), and a flaky check runs a test many times on one server.

NAME="${CLICKHOUSE_DATABASE}_06251"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"

# The formats read from the buffer of the file itself, without parallel parsing.
# The rows parsed in batches are counted for the query itself, so it is not sent to replicas.
SETTINGS="input_format_allow_errors_num = 1000000, input_format_allow_errors_ratio = 1, input_format_parallel_parsing = 0, enable_parallel_replicas = 0"

for format in CSV TSV
do
    if [ "$format" = "CSV" ]; then delimiter=','; else delimiter='\t'; fi

    for case in number date_frequent date_rare
    do
        case "$case" in
            number)
                type="UInt64"; rows=2000; every=50
                value="toString(number * 3)"; malformed="concat('x', toString(number))"; result="sum(v)" ;;
            date_frequent)
                type="Date"; rows=600; every=10
                value="toString(toDate('2020-01-01') + number % 1000)"; malformed="'xx'"; result="sum(toUInt16(v))" ;;
            date_rare)
                type="Date"; rows=3000; every=500
                value="toString(toDate('2020-01-01') + number % 1000)"; malformed="'xx'"; result="sum(toUInt16(v))" ;;
        esac

        file="${NAME}_${case}.${format}"
        ${CLICKHOUSE_CLIENT} --query "
            INSERT INTO FUNCTION file('${file}', TSVRaw, 'line String')
            SELECT concat(toString(number), '${delimiter}', if(number % ${every} = 7, ${malformed}, ${value})) FROM numbers(${rows})
            SETTINGS engine_file_truncate_on_insert = 1"

        echo "${format} ${case}"
        for batch in 0 1
        do
            ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_${format}_${case}_${batch}" --query "
                SELECT count(), sum(a), ${result} FROM file('${file}', ${format}, 'a UInt64, v ${type}')
                SETTINGS input_format_text_batch_parsing = ${batch}, ${SETTINGS}"
        done
    done
done

rm -f "${CLICKHOUSE_USER_FILES:?}/${NAME}"_*

${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;

    -- The rows that were read are the rows without errors.
    WITH ProfileEvents['TextFormatRowsParsedInBatches'] AS rows_in_batches
    SELECT
        replaceOne(query_id, '${QUERY_ID}_', '') AS query,
        multiIf(
            rows_in_batches = 0, 'no rows in batches',
            rows_in_batches < 0.3 * read_rows, 'few rows in batches',
            rows_in_batches > 0.75 * read_rows, 'most rows in batches',
            concat(toString(rows_in_batches), ' of ', toString(read_rows)))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${QUERY_ID}\\_%'
    ORDER BY query;
"
