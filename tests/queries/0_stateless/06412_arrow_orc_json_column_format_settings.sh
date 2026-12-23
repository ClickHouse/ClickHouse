#!/usr/bin/env bash
# Tags: no-fasttest
# The Arrow and ORC readers parse a `String` read into a `JSON` column with the format settings of the query, as the
# text formats and `CAST` do: https://github.com/ClickHouse/ClickHouse/issues/143499

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}".*' EXIT

for format in Arrow ArrowStream ORC
do
    echo "-- $format"
    $CLICKHOUSE_LOCAL -q "
        SELECT
            '{\"ts\":\"2026-01-01T12:34:56.789Z\"}' AS iso,
            ['{\"ts\":\"2026-01-01T12:34:56.789Z\"}'] AS iso_array,
            '{\"ts\":\"2026-01-01 12:34:56\"}' AS basic,
            '{\"ts\":1767270896789}' AS millis,
            CAST(tuple(toDateTime64('2023-11-14 22:13:20.123456789', 9, 'UTC')) AS Tuple(ts DateTime64(9, 'UTC'))) AS struct
        FORMAT $format" > "${DATA_FILE}.${format}"

    # A typed `DateTime64` path is parsed with `date_time_input_format`, on `INSERT` as in the issue and nested in
    # an `Array`; a dynamic path gets the type the settings infer; a number is read as the raw value of `DateTime64`.
    $CLICKHOUSE_LOCAL -q "
        CREATE TABLE t (iso JSON(ts DateTime64(3, 'UTC'))) ENGINE = Memory;
        INSERT INTO t FROM INFILE '${DATA_FILE}.${format}' SETTINGS date_time_input_format = 'best_effort' FORMAT $format;
        SELECT iso FROM t;
        SELECT iso_array FROM file('${DATA_FILE}.${format}', $format, 'iso_array Array(JSON(ts DateTime64(3, \'UTC\')))')
            SETTINGS date_time_input_format = 'best_effort';
        SELECT dynamicType(basic.ts) FROM file('${DATA_FILE}.${format}', $format, 'basic JSON')
            SETTINGS input_format_try_infer_datetimes = 0;
        SELECT millis FROM file('${DATA_FILE}.${format}', $format, 'millis JSON(ts DateTime64(3, \'UTC\'))')
            SETTINGS input_format_read_datetime_number_as_raw_value = 1;"
done

# A value the reader writes as text, converting a struct to `JSON` or to `String`, does not depend on the output settings
# of the query. ORC stores a timestamp without its time zone, so the struct is read only from the Arrow formats.
for format in Arrow ArrowStream
do
    echo "-- $format, struct"
    $CLICKHOUSE_LOCAL -q "
        SELECT toUnixTimestamp64Nano(struct.ts) FROM file('${DATA_FILE}.${format}', $format, 'struct JSON(ts DateTime64(9, \'UTC\'))')
            SETTINGS date_time_output_format = 'unix_timestamp', input_format_read_datetime_number_as_raw_value = 1;
        SELECT struct FROM file('${DATA_FILE}.${format}', $format, 'struct String') SETTINGS date_time_output_format = 'iso';"
done
