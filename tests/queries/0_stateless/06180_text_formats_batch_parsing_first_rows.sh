#!/usr/bin/env bash
# Tags: no-fasttest
# ^ the test reads from an object storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The rows of `CSV` and `TabSeparated` are read in batches (the setting `input_format_text_batch_parsing`) from the first row
# of the data, also if the buffer has no data before the first read. The buffer of a small file in an object storage is such,
# and its position is a null pointer then; the buffer of a local file is empty.
# Nothing reads from the buffer before the first row here: the first column is a `String` and the header is not detected,
# and a byte order mark is looked for only if the text of the first column is valid UTF-8 or the file can have a header.
# A batch never has the last row of a buffer, so three of the four rows of a `CSV` file are read in batches,
# and two of a `TabSeparated` file, whose first row is always read by the reader of rows.
# The buffer of an empty file has no data after a read as well.

NAME="${CLICKHOUSE_DATABASE}_06180"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}${RANDOM}"
STRUCTURE="s String, x UInt64, t String"

# The formats read from the buffer of the file itself, without parallel parsing, and the file in the object storage
# is read with a prefetch. The rows parsed in batches are counted for the query itself, so it is not sent to replicas.
SETTINGS="input_format_csv_detect_header = 0, input_format_tsv_detect_header = 0, input_format_parallel_parsing = 0, remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, enable_parallel_replicas = 0"

for source in s3 file
do
    for format in CSV TSV
    do
        for rows in 0 4 1000
        do
            if [ "$source" = "s3" ]
            then
                table="s3(s3_conn, filename = '${NAME}/${rows}.${format}', format = ${format}, structure = '${STRUCTURE}')"
                table_of_empty_file="s3(s3_conn, filename = '${NAME}/${rows}.${format}', format = RawBLOB, structure = 's String')"
            else
                table="file('${NAME}_${rows}.${format}', ${format}, '${STRUCTURE}')"
                table_of_empty_file="file('${NAME}_${rows}.${format}', RawBLOB, 's String')"
            fi

            # An empty file is written as a value without bytes, so that the file is created.
            if [ "$rows" = "0" ]
            then
                ${CLICKHOUSE_CLIENT} --query "
                    INSERT INTO FUNCTION ${table_of_empty_file} SELECT ''
                    SETTINGS s3_truncate_on_insert = 1, engine_file_truncate_on_insert = 1"
            else
                ${CLICKHOUSE_CLIENT} --query "
                    INSERT INTO FUNCTION ${table}
                    SELECT concat('row ', toString(number)) AS s, number AS x, repeat('a', 100) AS t FROM numbers(${rows})
                    SETTINGS s3_truncate_on_insert = 1, engine_file_truncate_on_insert = 1"
            fi

            echo "${source} ${format} ${rows}"
            for batch in 0 1
            do
                ${CLICKHOUSE_CLIENT} --query_id "${QUERY_ID}_${source}_${format}_${rows}_${batch}" --query "
                    SELECT count(), sum(cityHash64(*)) FROM ${table}
                    SETTINGS input_format_text_batch_parsing = ${batch}, ${SETTINGS}"
            done
        done
    done
done

rm -f "${CLICKHOUSE_USER_FILES:?}/${NAME}"_*

# The rows parsed in batches: see above for a file of four rows; most of the rows of a larger file,
# which can be read in several buffers.
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;

    WITH ProfileEvents['TextFormatRowsParsedInBatches'] AS rows_in_batches
    SELECT
        replaceOne(query_id, '${QUERY_ID}_', '') AS query,
        if(query LIKE '%\\_4\\_%' OR rows_in_batches <= 900, toString(rows_in_batches), 'more than 900')
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${QUERY_ID}\\_%'
    ORDER BY query;
"
