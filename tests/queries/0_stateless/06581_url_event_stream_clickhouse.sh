#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Reads what ClickHouse itself sends with `framing_output_format = 'EventStream'`, from the HTTP interface of this server.

# A `data` packet ends at the end of every block, so 5 rows are in 3 packets.
URL="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?http_response_buffer_size=0&output_format_parallel_formatting=0&max_threads=1&max_block_size=2"
FRAMED_URL="${URL}&framing_output_format=EventStream"
QUERY="SELECT+toUInt32(number)+AS+n,+concat('row+',toString(number))+AS+s+FROM+numbers(5)"
STRUCTURE="n UInt32, s String"

CLIENT="$CLICKHOUSE_CLIENT --framing_input_format EventStream"

for format in JSONEachRow CSV TSV RowBinary Native
do
    echo "--- $format"
    $CLIENT --query "SELECT event, id, retry, n, s FROM url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+${format}\$\$, '$format', '$STRUCTURE') ORDER BY n"
    $CLIENT --query "SELECT count(), uniqExact(data) FROM url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+${format}\$\$, '$format', '$STRUCTURE')"
done

echo "--- the raw packets, decoded"
$CLIENT --query "SELECT n, data FROM url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+JSONEachRow\$\$, 'JSONEachRow', '$STRUCTURE') ORDER BY n"

echo "--- schema inference"
$CLIENT --query "DESCRIBE url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+JSONEachRow\$\$, 'JSONEachRow')"
$CLIENT --query "DESCRIBE url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+Native\$\$, 'Native')"

echo "--- totals and extremes are not rows"
TOTALS_QUERY="SELECT+intDiv(number,2)+AS+k,+count()+AS+c+FROM+numbers(4)+GROUP+BY+k+WITH+TOTALS+ORDER+BY+k+FORMAT+TSV"
$CLIENT --query "SELECT event, k, c FROM url('${FRAMED_URL}&extremes=1&query=${TOTALS_QUERY}', 'TSV', 'k UInt64, c UInt64') ORDER BY k"

echo "--- only the first packet has the header"
$CLIENT --query "SELECT * FROM url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+CSVWithNames\$\$, 'CSVWithNames', '$STRUCTURE')" 2>&1 \
    | grep -o -m1 "Cannot read an event stream of ClickHouse in the format CSVWithNames"
$CLIENT --query "DESCRIBE url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+CSVWithNames\$\$, 'CSVWithNames')" 2>&1 \
    | grep -o -m1 "Cannot read an event stream of ClickHouse in the format CSVWithNames"

echo "--- a row that is equal to the name of the column"
$CLIENT --query "SELECT count() FROM (SELECT n FROM url(\$\$${FRAMED_URL}&query=SELECT+'n'+AS+n+FROM+numbers(3)+FORMAT+CSV\$\$, 'CSV', 'n String'))"

echo "--- one document for the whole result"
$CLIENT --query "SELECT * FROM url(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+JSON\$\$, 'JSON', '$STRUCTURE')" 2>&1 \
    | grep -o -m1 "every packet of ClickHouse is read on its own"

echo "--- an exception in the middle"
FAILING_QUERY="SELECT+toUInt32(number)+AS+n,+throwIf(number=3,'planned+failure')+AS+f+FROM+numbers(5)+FORMAT+JSONEachRow"
$CLIENT --query "SELECT * FROM url(\$\$${FRAMED_URL}&query=${FAILING_QUERY}\$\$, 'JSONEachRow', 'n UInt32, f UInt8')" 2>&1 \
    | grep -o -m1 "Received an exception in the event stream: Code: 395"

echo "--- an ordinary response"
$CLIENT --query "SELECT * FROM url(\$\$${URL}&query=${QUERY}+FORMAT+JSONEachRow\$\$, 'JSONEachRow', '$STRUCTURE')" 2>&1 \
    | grep -o -m1 "the Content-Type of the response is '.*' instead of 'text/event-stream'"

echo "--- the URL table engine"
$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS events;
    CREATE TABLE events ($STRUCTURE) ENGINE = URL(\$\$${FRAMED_URL}&query=${QUERY}+FORMAT+JSONEachRow\$\$, 'JSONEachRow')
    SETTINGS framing_input_format = 'EventStream';
    SELECT event, * FROM events ORDER BY n;
    DETACH TABLE events PERMANENTLY;
    ATTACH TABLE events;
    SELECT event, * FROM events ORDER BY n LIMIT 1;
    SELECT count() FROM events;
    DROP TABLE events;"
