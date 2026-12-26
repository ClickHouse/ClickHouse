#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The rows of `CSV` and `TabSeparated` are parsed in batches (the setting `input_format_text_batch_parsing`):
# the data inserted with and without it is the same, and the batches are in fact used.
# The inserts are synchronous, so that the rows parsed in batches are counted for the query.
# The size of a chunk of the parallel parsing is set, so that the data of every insert is about 18 chunks.
# With the least of its randomized values (1024 bytes) the data is 4400 chunks, and one insert takes more than
# half a minute on a server with `ThreadFuzzer` (the flaky check), whether the rows are parsed in batches or not.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

STRUCTURE="id UInt64, i8 Int8, u16 UInt16, i32 Int32, u64 UInt64, s String, t String, n Nullable(Int64), ns Nullable(String), d Date, dt DateTime('UTC'), f Float64, l LowCardinality(String)"

QUERY="SELECT
    number AS id,
    toInt8(number % 256 - 128) AS i8,
    toUInt16(cityHash64(number, 1) % 65536) AS u16,
    toInt32(cityHash64(number, 2) % 4000000000 - 2000000000) AS i32,
    cityHash64(number, 3) AS u64,
    ['', 'a', 'hello world', 'tab\there', 'line\nfeed', 'back\\\\slash', 'quote \"x\"', 'comma, semicolon;', repeat('long', number % 97), ' spaces ', '\\\\N', 'carriage\rreturn'][number % 12 + 1] AS s,
    toString(cityHash64(number, 4) % 1000000) AS t,
    if(number % 7 = 0, NULL, toInt64(cityHash64(number, 5))) AS n,
    if(number % 5 = 0, NULL, ['', 'x', 'NULL', 'a\tb'][number % 4 + 1]) AS ns,
    toDate('2000-01-01') + number % 20000 AS d,
    toDateTime('2000-01-01 00:00:00', 'UTC') + number * 7919 % 2000000000 AS dt,
    number / 7 AS f,
    toLowCardinality(toString(number % 10)) AS l
FROM numbers(30000)"

# `CSV_CRLF` is `CSV` with the rows that end with `\r\n`.
for case in TSV CSV TSVRaw CSVWithNames TSVWithNamesAndTypes CSV_CRLF
do
    format="${case%_CRLF}"

    # No tabs and line feeds in the values of the format without escaping.
    if [ "$case" = "TSVRaw" ]
    then
        ${CLICKHOUSE_CLIENT} --query "SELECT * REPLACE (replaceRegexpAll(s, '[\t\n]', ' ') AS s, replaceRegexpAll(ns, '[\t\n]', ' ') AS ns) FROM (${QUERY}) FORMAT ${format}" > "${DATA_FILE}"
    elif [ "$case" = "CSV_CRLF" ]
    then
        ${CLICKHOUSE_CLIENT} --output_format_csv_crlf_end_of_line 1 --query "${QUERY} FORMAT ${format}" > "${DATA_FILE}"
    else
        ${CLICKHOUSE_CLIENT} --query "${QUERY} FORMAT ${format}" > "${DATA_FILE}"
    fi

    for batch in 0 1
    do
        ${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_${batch} (${STRUCTURE}) ENGINE = Memory"
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_${case}_${batch}&input_format_text_batch_parsing=${batch}&async_insert=0&min_chunk_bytes_for_parallel_parsing=262144&query=INSERT+INTO+t_${batch}+FORMAT+${format}" --data-binary "@${DATA_FILE}"
    done

    echo "${case}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count(), sum(cityHash64(*)) FROM t_0;
        SELECT count(), sum(cityHash64(*)) FROM t_1;
        DROP TABLE t_0;
        DROP TABLE t_1;
    "
done

rm -f "${DATA_FILE}"

# The entry of an HTTP query gets to the query log after the response is sent: wait for the entries of all the inserts.
for _ in $(seq 1 60)
do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    count=$(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\_%'")
    [ "$count" -ge 12 ] && break
    sleep 0.5
done

${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(query_id, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''), ProfileEvents['TextFormatRowsParsedInBatches'] > 15000
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\_%'
    ORDER BY query_id;
"
