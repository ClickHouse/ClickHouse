#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest.

# The abbreviations and offsets that a query can name a time zone by (`PST`, `UTC+3`) are aliases, a
# convention of ClickHouse. They are not accepted where the name is read from, or written to, the
# metadata of a file: another program can mean another zone by the same text. For Java, which writes
# most ORC files, `PST` is the zone of Los Angeles with its daylight saving time, while here it is
# the fixed offset of eight hours. Reading such a file with the meaning of ClickHouse would shift
# the timestamps of the summer by an hour without a word.
# https://github.com/ClickHouse/pg_clickhouse/issues/582

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.orc"
ALIAS_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_alias.orc"
trap 'rm -f "${DATA_FILE}" "${ALIAS_FILE}"' EXIT

QUERY="SELECT toDateTime64('2024-07-15 10:30:45', 3, 'UTC') AS ts FORMAT ORC"

echo "--- the writer: the name goes into the file ---"
for zone in 'PST' '+03:00' 'UTC+3' 'Z'
do
    $CLICKHOUSE_LOCAL -q "${QUERY} SETTINGS output_format_orc_writer_time_zone_name = '${zone}'" 2>&1 > /dev/null \
        | grep -o -F "Time zone ${zone} is not supported" | head -n 1
done

# A canonical name is written as before. The file is not compressed, so that the name can be found in it.
$CLICKHOUSE_LOCAL -q "${QUERY} SETTINGS output_format_orc_writer_time_zone_name = 'GMT', output_format_orc_compression_method = 'none'" > "${DATA_FILE}"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('${DATA_FILE}', 'ORC')"

echo "--- the reader: a file whose writer names its zone PST ---"
# The file above with the name of the zone of its writer replaced: both names have three bytes.
python3 -c "
import sys
data = open(sys.argv[1], 'rb').read()
print('occurrences of the name of the zone:', data.count(b'GMT'))
open(sys.argv[2], 'wb').write(data.replace(b'GMT', b'PST'))
" "${DATA_FILE}" "${ALIAS_FILE}"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('${ALIAS_FILE}', 'ORC')" 2>&1 | grep -o -F "Time zone PST is not supported" | head -n 1

echo "--- the zone of the reader is named by the query, so it can be an alias ---"
$CLICKHOUSE_LOCAL -q "
    SELECT
        (SELECT toString(ts) FROM file('${DATA_FILE}', 'ORC') SETTINGS input_format_orc_reader_time_zone_name = 'PST')
            = (SELECT toString(ts) FROM file('${DATA_FILE}', 'ORC') SETTINGS input_format_orc_reader_time_zone_name = 'Fixed/UTC-08:00:00'),
        (SELECT toString(ts) FROM file('${DATA_FILE}', 'ORC') SETTINGS input_format_orc_reader_time_zone_name = 'PST')
            = (SELECT toString(ts) FROM file('${DATA_FILE}', 'ORC') SETTINGS input_format_orc_reader_time_zone_name = 'America/Los_Angeles')"
