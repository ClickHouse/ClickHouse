#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Framing formats multiplex data, totals, extremes, progress, logs, and profile events packets
# in a single HTTP response stream. The number of progress and profile events packets depends
# on timing, so these packets are filtered out where the exact output is checked.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"

# A `data` packet follows every output block boundary. For the aggregation queries below, pin the
# settings that determine these boundaries (the number of threads, two-level aggregation, the output
# block size, and external sorting), so the result is a single block and the number of `data` packets
# is deterministic regardless of the settings randomization in CI.
SINGLE_BLOCK="&max_threads=1&group_by_two_level_threshold=0&group_by_two_level_threshold_bytes=0"
SINGLE_BLOCK="${SINGLE_BLOCK}&max_block_size=65535&max_bytes_before_external_sort=0&max_bytes_ratio_before_external_sort=0"

# Prints "<packet kind> | <payload>" for the packets of an `EventStream` response. A block of formatted
# data is base64-encoded into a single `data:` field, so the `data`, `totals` and `extremes` payloads
# are decoded here (one output line per line of the decoded payload); the auxiliary packets are JSON and
# are printed as they are. The timing-dependent `progress` and `profile_events` packets are dropped.
event_stream_packets() {
    awk '/^event: /{name=$2; next} /^data: /{if (name != "progress" && name != "profile_events") print name" "substr($0, 7)}' \
    | while read -r name payload; do
        case "$name" in
            data|totals|extremes) echo "$payload" | base64 --decode | awk -v kind="$name" '{print kind" | "$0}' ;;
            *) echo "$name | $payload" ;;
        esac
    done
}

echo '--- JSONEachPacketString, data packets follow block boundaries'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&max_block_size=2" \
    -d "SELECT number FROM numbers(3) FORMAT JSONEachRow" \
    | grep -v -e '"packet":"progress"' -e '"packet":"profile_events"'

echo '--- JSONEachPacketString, totals and extremes'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&extremes=1${SINGLE_BLOCK}" \
    -d "SELECT intDiv(number, 2) AS k, count() AS c FROM numbers(4) GROUP BY k WITH TOTALS ORDER BY k FORMAT TSV" \
    | grep -v -e '"packet":"progress"' -e '"packet":"profile_events"'

echo '--- framing makes JSONCompactEachRow emit totals and extremes (dropped in the plain output)'
${CLICKHOUSE_CURL} -sS "${URL}&extremes=1${SINGLE_BLOCK}" \
    -d "SELECT intDiv(number, 2) AS k, count() AS c FROM numbers(4) GROUP BY k WITH TOTALS ORDER BY k FORMAT JSONCompactStringsEachRowWithNamesAndTypes"
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&extremes=1${SINGLE_BLOCK}" \
    -d "SELECT intDiv(number, 2) AS k, count() AS c FROM numbers(4) GROUP BY k WITH TOTALS ORDER BY k FORMAT JSONCompactStringsEachRowWithNamesAndTypes" \
    | event_stream_packets

echo '--- the concatenation of the payloads is exactly the output of the format'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketBase64&extremes=1${SINGLE_BLOCK}" \
    -d "SELECT intDiv(number, 2) AS k, count() AS c FROM numbers(4) GROUP BY k WITH TOTALS ORDER BY k FORMAT TSV" \
    | grep -v -e '"packet":"progress"' -e '"packet":"profile_events"' | sed -E 's/.*"data":"([^"]*)".*/\1/' \
    | while read -r encoded_payload; do echo "$encoded_payload" | base64 --decode; done

echo '--- JSONEachPacketBase64, payload decodes to the JSONEachRow output'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketBase64" \
    -d "SELECT number FROM numbers(3) FORMAT JSONEachRow" \
    | grep '"packet":"data"' | sed -E 's/.*"data":"([^"]*)".*/\1/' \
    | while read -r encoded_payload; do echo "$encoded_payload" | base64 --decode; done

echo '--- EventStream'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&extremes=1${SINGLE_BLOCK}" \
    -d "SELECT intDiv(number, 2) AS k, count() AS c FROM numbers(4) GROUP BY k WITH TOTALS ORDER BY k FORMAT TSV" \
    | event_stream_packets

echo '--- EventStream, payload without a trailing newline'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d "SELECT number FROM numbers(3) FORMAT Values" \
    | event_stream_packets

# A client rebuilds the payload by base64-decoding the single `data:` field of every event and
# concatenating the results. Do that here and compare byte-for-byte with the unframed output: the
# trailing newline that line-based formats emit must survive the round trip.
echo '--- EventStream reconstructs the payload byte-for-byte, including the trailing newline'
expected_output=$(mktemp "$CLICKHOUSE_TMP/04512_expected_XXXXXX")
reconstructed_output=$(mktemp "$CLICKHOUSE_TMP/04512_reconstructed_XXXXXX")
${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT number FROM numbers(3) FORMAT TSV" > "$expected_output"
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d "SELECT number FROM numbers(3) FORMAT TSV" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' \
    | while IFS= read -r payload; do printf '%s' "$payload" | base64 -d; done > "$reconstructed_output"
if cmp -s "$expected_output" "$reconstructed_output"; then echo 'byte-exact round trip: OK'; else echo 'byte-exact round trip: MISMATCH'; fi
rm -f "$expected_output" "$reconstructed_output"

echo '--- framing works with HTTP compression'
${CLICKHOUSE_CURL} -sS --compressed "${URL}&framing_output_format=JSONEachPacketBase64&enable_http_compression=1" \
    -d "SELECT number FROM numbers(3) FORMAT JSONEachRow" \
    | grep '"packet":"data"' | sed -E 's/.*"data":"([^"]*)".*/\1/' \
    | while read -r encoded_payload; do echo "$encoded_payload" | base64 --decode; done

echo '--- EventStream content type'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" -d "SELECT 1"

# The two `JSONEachPacket` variants encode the `data` field differently, so their content types
# differ: the `payload` parameter says how to decode it, and only the base64 variant, which makes
# the whole stream valid UTF-8 regardless of the payload bytes, promises `charset=UTF-8`.
echo '--- JSONEachPacket content type'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=JSONEachPacketString" -d "SELECT 1"
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=JSONEachPacketBase64" -d "SELECT 1"

# The payload encoding is a property of the framing format, not of the data: a non-UTF-8 payload
# does not change the advertised content type, and `JSONEachPacketString` never claims UTF-8 even
# for a payload that is valid UTF-8.
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=JSONEachPacketBase64" \
    -d "SELECT unhex('FF') AS s FORMAT JSONEachRow"
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT 'Hello' AS s FORMAT JSONEachRow"

echo '--- progress packets are sent'
progress_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&interactive_delay=0" \
    -d "SELECT sum(number) FROM numbers(1000000) FORMAT JSONEachRow" | grep -c '"packet":"progress"')
[ "$progress_packets" -ge 1 ] && echo 'progress packets: OK'

echo '--- None framing format works as if no framing is used'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=None" -d "SELECT number FROM numbers(3) FORMAT JSONEachRow"

echo '--- unknown framing format'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=Unknown" -d "SELECT 1" | grep -o -m1 "Unexpected value of FramingOutputFormat: 'Unknown'"

echo '--- exception is written as a packet (streaming)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&max_block_size=1" \
    -d "SELECT throwIf(number = 2) FROM numbers(10) FORMAT JSONEachRow" | grep -c '"packet":"exception"'

echo '--- exception is written as a packet (wait_end_of_query)'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_wait_end_of_query=1&framing_output_format=JSONEachPacketString&max_block_size=1" \
    -d "SELECT throwIf(number = 2) FROM numbers(10) FORMAT JSONEachRow" | grep -c '"packet":"exception"'

echo '--- exception is written as a packet (parse error)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT wrong syntax here" | grep -c '"packet":"exception"'

echo '--- framing is rejected for formats that defer totals and extremes to finalize (Template)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT 1 AS k FORMAT Template SETTINGS format_template_row_format = '\${k:CSV}\n', format_template_resultset_format = '\${data}'" \
    | grep -o -m1 'is not compatible with framing formats'

# `setFraming` throws this rejection after the output format was already created, so the
# exception-recovery path must not reuse the leftover unframed format: the error is still
# delivered as a framed `exception` packet.
echo '--- the deferred-totals rejection is delivered as a framed exception packet'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT 1 AS k FORMAT Template SETTINGS format_template_row_format = '\${k:CSV}\n', format_template_resultset_format = '\${data}'" \
    | grep -c '"packet":"exception"'

# The exception-only framing uses a `Null` carrier format, so the exception is framed even when the
# query's own format cannot be constructed on the exception path (here `Template` references a column
# of the header, which is empty when the query failed before producing a header).
echo '--- an exception raised before the output format exists is framed even for Template'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT k FROM table_does_not_exist_04512 FORMAT Template SETTINGS format_template_row_format = '\${k:CSV}\n', format_template_resultset_format = '\${data}'" \
    | grep -c '"packet":"exception"'

# `EventStream` base64-encodes the payloads, signalling it with a `payload=base64` content-type
# parameter, so any output format is carried - including binary formats and raw passthrough formats
# that write the column bytes verbatim. The base64-decoded payload is byte-for-byte the output the
# format would have produced without framing.
echo '--- EventStream base64-encodes binary output formats (Native)'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d "SELECT number FROM numbers(3) FORMAT Native"
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d "SELECT number FROM numbers(3) FORMAT Native" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT number FROM numbers(3) FORMAT Native") \
    && echo 'Native payload round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString is still rejected for binary output formats (RowBinary)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT RowBinary" \
    | grep -o -m1 'is not compatible with the output format RowBinary'

echo '--- EventStream base64-encodes always-raw output formats (RawBLOB)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d "SELECT toString(number) FROM numbers(3) FORMAT RawBLOB" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT toString(number) FROM numbers(3) FORMAT RawBLOB") \
    && echo 'RawBLOB payload round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString is still rejected for text-labeled raw output formats (TSVRaw)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT TSVRaw" \
    | grep -o -m1 'is not compatible with the output format TSVRaw'

echo '--- JSONEachPacketString is still rejected for text-labeled raw output formats (HiveText)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT HiveText" \
    | grep -o -m1 'is not compatible with the output format HiveText'

echo '--- JSONEachPacketBase64 carries binary output formats (Native)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketBase64${SINGLE_BLOCK}" \
    -d "SELECT number FROM numbers(3) FORMAT Native" \
    | grep -c '"packet":"data"'

echo '--- JSONEachPacketBase64 carries raw output formats (RawBLOB)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketBase64${SINGLE_BLOCK}" \
    -d "SELECT toString(number) FROM numbers(3) FORMAT RawBLOB" \
    | grep -c '"packet":"data"'

# Some formats produce raw bytes only under certain settings: `CustomSeparated` with the `Raw` escaping
# rule writes the column bytes verbatim (like `TSVRaw`), so it is treated the same as the other raw
# passthrough formats. This is detected with a settings-aware capability check.
echo '--- JSONEachPacketString is rejected for CustomSeparated with the Raw escaping rule'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=Raw" \
    -d "SELECT number FROM numbers(3) FORMAT CustomSeparated" \
    | grep -o -m1 'is not compatible with the output format CustomSeparated'

echo '--- EventStream base64-encodes CustomSeparated with the Raw escaping rule'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream&format_custom_escaping_rule=Raw" \
    -d "SELECT toString(number) FROM numbers(3) FORMAT CustomSeparated"

echo '--- JSONEachPacketString accepts CustomSeparated with an escaping rule that escapes (Escaped)'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=Escaped" \
    -d "SELECT number FROM numbers(3) FORMAT CustomSeparated" | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'CustomSeparated (Escaped) accepted: OK'

# When the failure is the framing/output-format compatibility check itself, the error is still delivered
# as a framed `exception` packet (the exception is always JSON regardless of the output format), rather
# than a plain HTTP error body, so the client can always parse the response as a stream of packets.
echo '--- a compatibility error is delivered as a framed exception packet (streaming)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT RowBinary" | grep -c '"packet":"exception"'

echo '--- a compatibility error is delivered as a framed exception packet (wait_end_of_query)'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_wait_end_of_query=1&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT RowBinary" | grep -c '"packet":"exception"'

# A carriage return (`\r`) cannot be embedded verbatim in server-sent events (they treat it as a line
# terminator), and the payloads carry one whenever the data or the settings produce it - for example
# `TSV` with a CRLF row terminator. Base64 carries it: the decoded payload keeps the `\r\n` byte-for-byte.
echo '--- EventStream carries TSV with a CRLF row terminator'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&output_format_tsv_crlf_end_of_line=1${SINGLE_BLOCK}" \
    -d "SELECT number FROM numbers(3) FORMAT TSV" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&output_format_tsv_crlf_end_of_line=1" -d "SELECT number FROM numbers(3) FORMAT TSV") \
    && echo 'TSV CRLF payload round-trips' || echo 'MISMATCH'

# The carriage return can also come from the data itself: the CSV quoting passes `\r` inside a `String`
# value through verbatim, and the decoded payload reproduces the unframed output byte-for-byte.
echo '--- EventStream carries CSV with a carriage return in the data'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d "SELECT 'a\rb' FORMAT CSV" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT 'a\rb' FORMAT CSV") \
    && echo 'CSV payload with a carriage return round-trips' || echo 'MISMATCH'

echo '--- EventStream carries formats that write values without escaping (Vertical)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d "SELECT 'a\rb' AS x FORMAT Vertical" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT 'a\rb' AS x FORMAT Vertical") \
    && echo 'Vertical payload with a carriage return round-trips' || echo 'MISMATCH'

echo '--- EventStream carries SQLInsert with a carriage return in the table name setting'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&output_format_sql_insert_table_name=a%0Db${SINGLE_BLOCK}" \
    -d "SELECT 1 FORMAT SQLInsert" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&output_format_sql_insert_table_name=a%0Db" -d "SELECT 1 FORMAT SQLInsert") \
    && echo 'SQLInsert payload with a carriage return in the table name round-trips' || echo 'MISMATCH'

# The content type does not depend on the output format or its settings: every `EventStream` response
# base64-encodes its payloads, so the `payload=base64` parameter is always there.
echo '--- EventStream content type does not depend on the output format'
for format_query in "SELECT 1 FORMAT PrettyCompact" "SELECT 1 FORMAT XML" "SELECT 1 FORMAT Markdown" "SELECT 1 FORMAT JSONEachRow"; do
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" -d "$format_query"
done
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream&format_custom_escaping_rule=Escaped" \
    -d "SELECT 1 FORMAT CustomSeparated"

echo '--- JSONEachPacketString accepts CSV with a carriage return in the data (escaped in the JSON string)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString${SINGLE_BLOCK}" \
    -d "SELECT 'a\rb' FORMAT CSV" \
    | grep -v -e '"packet":"progress"' -e '"packet":"profile_events"'

# `JSONEachPacketString` puts the payload bytes into a JSON string, which escapes `\r`, so a CRLF row
# terminator is carried losslessly and the format is not rejected.
echo '--- JSONEachPacketString accepts TSV with a CRLF row terminator (the carriage return is escaped)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_tsv_crlf_end_of_line=1${SINGLE_BLOCK}" \
    -d "SELECT number FROM numbers(3) FORMAT TSV" \
    | grep -v -e '"packet":"progress"' -e '"packet":"profile_events"'

# The `*WithProgress` output formats write progress as in-band rows that are part of their own output.
# A framing format delivers progress as separate `progress` packets instead, so it rejects them, and the
# error is delivered as a framed `exception` packet.
echo '--- framing is rejected for output formats that write progress in-band (JSONEachRowWithProgress)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT JSONEachRowWithProgress" \
    | grep -o -m1 'writes progress in-band'

echo '--- the in-band-progress rejection is delivered as a framed exception packet'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT number FROM numbers(3) FORMAT JSONEachRowWithProgress" \
    | grep -c '"packet":"exception"'

# When the query fails before any output is produced (for example an unknown table), the exception stream
# must carry only the `exception` packet: the real output format must not write its empty skeleton (for
# `FORMAT JSON`, `{"meta":[],"data":[],...}`) as a `data` packet.
echo '--- exception-only stream carries no data packet, only the exception (FORMAT JSON, streaming)'
response=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT * FROM no_such_table_04512 FORMAT JSON")
echo "data packets: $(echo "$response" | grep -c '"packet":"data"')"
echo "exception packets: $(echo "$response" | grep -c '"packet":"exception"')"

echo '--- exception-only stream carries no data packet, only the exception (FORMAT JSON, wait_end_of_query)'
response=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_wait_end_of_query=1&framing_output_format=JSONEachPacketString" \
    -d "SELECT * FROM no_such_table_04512 FORMAT JSON")
echo "data packets: $(echo "$response" | grep -c '"packet":"data"')"
echo "exception packets: $(echo "$response" | grep -c '"packet":"exception"')"

# Some output formats write literal setting values verbatim, so a setting that is not valid UTF-8 makes
# the output non-textual even when the escaping rule itself escapes the data. This is knowable from the
# settings, so the text framings reject or base64-encode the output the same way as for the always-raw
# formats. `CustomSeparated` writes its delimiters verbatim (here `format_custom_row_after_delimiter`),
# and `SQLInsert` writes `output_format_sql_insert_table_name` verbatim.
echo '--- JSONEachPacketString is rejected for CustomSeparated with a non-UTF-8 delimiter'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=Escaped&format_custom_row_after_delimiter=%FF%0A" \
    -d "SELECT 1 FORMAT CustomSeparated" \
    | grep -o -m1 'is not compatible with the output format CustomSeparated'

echo '--- EventStream base64-encodes CustomSeparated with a non-UTF-8 delimiter'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream&format_custom_escaping_rule=Escaped&format_custom_row_after_delimiter=%FF%0A" \
    -d "SELECT 1 FORMAT CustomSeparated"
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&format_custom_escaping_rule=Escaped&format_custom_row_after_delimiter=%FF%0A${SINGLE_BLOCK}" \
    -d "SELECT 1 FORMAT CustomSeparated" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&format_custom_escaping_rule=Escaped&format_custom_row_after_delimiter=%FF%0A" -d "SELECT 1 FORMAT CustomSeparated") \
    && echo 'CustomSeparated payload with a non-UTF-8 delimiter round-trips' || echo 'MISMATCH'

# A valid multi-byte UTF-8 delimiter (here U+2713 CHECK MARK) must not be misdetected as raw bytes.
echo '--- JSONEachPacketString accepts CustomSeparated with a valid UTF-8 (multi-byte) delimiter'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=Escaped&format_custom_row_after_delimiter=%E2%9C%93%0A" \
    -d "SELECT 1 FORMAT CustomSeparated" | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'CustomSeparated (valid UTF-8 delimiter) accepted: OK'

echo '--- JSONEachPacketString is rejected for SQLInsert with a non-UTF-8 table name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_sql_insert_table_name=a%FFb" \
    -d "SELECT 1 FORMAT SQLInsert" \
    | grep -o -m1 'is not compatible with the output format SQLInsert'

echo '--- EventStream base64-encodes SQLInsert with a non-UTF-8 table name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream&output_format_sql_insert_table_name=a%FFb" \
    -d "SELECT 1 FORMAT SQLInsert"
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&output_format_sql_insert_table_name=a%FFb${SINGLE_BLOCK}" \
    -d "SELECT 1 FORMAT SQLInsert" \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&output_format_sql_insert_table_name=a%FFb" -d "SELECT 1 FORMAT SQLInsert") \
    && echo 'SQLInsert payload with a non-UTF-8 table name round-trips' || echo 'MISMATCH'

# The column names of the header are also written verbatim by `SQLInsert` (`printColumnNames`), and a
# quoted identifier can contain arbitrary bytes (`SELECT 1 AS `a\xFFb``), so a non-UTF-8 column name is
# knowable before any row is written and is treated the same as a non-UTF-8 table name.
echo '--- JSONEachPacketString is rejected for SQLInsert with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT SQLInsert' \
    | grep -o -m1 'is not compatible with the output format SQLInsert'

echo '--- EventStream base64-encodes SQLInsert with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT SQLInsert'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT SQLInsert' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT SQLInsert') \
    && echo 'SQLInsert payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

# A valid multi-byte UTF-8 column name (here `col` followed by U+2713 CHECK MARK) must not be
# misdetected as raw bytes.
echo '--- JSONEachPacketString accepts SQLInsert with a valid UTF-8 (multi-byte) column name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `col\xE2\x9C\x93` FORMAT SQLInsert' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'SQLInsert (valid UTF-8 column name) accepted: OK'

# The value serializations also write some settings verbatim: the `Escaped` and `CSV` kinds write the
# `TSV` / `CSV` `NULL` representations (`SerializationNullable`) and the `Bool` representations
# (`SerializationBool`), the plain text kind of the presentational formats and of the `*Strings*` JSON
# variants writes the `Bool` representations, and `CSV` writes its field delimiter between the fields.
# All of these are knowable from the settings before any row is written, so a non-UTF-8 value makes the
# text framings reject the output, while the base64 framing still carries it byte-exactly.
echo '--- JSONEachPacketString is rejected for CSV with a non-UTF-8 NULL representation'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_csv_null_representation=%FF" \
    -d 'SELECT NULL::Nullable(UInt8) AS x FORMAT CSV' \
    | grep -o -m1 'is not compatible with the output format CSV'

echo '--- JSONEachPacketBase64 carries CSV with a non-UTF-8 NULL representation byte-exactly'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketBase64&format_csv_null_representation=%FF" \
    -d 'SELECT NULL::Nullable(UInt8) AS x FORMAT CSV' \
    | grep '"packet":"data"' | sed -E 's/.*"data":"([^"]*)".*/\1/' \
    | while read -r encoded_payload; do echo "$encoded_payload" | base64 --decode; done \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&format_csv_null_representation=%FF" -d 'SELECT NULL::Nullable(UInt8) AS x FORMAT CSV') \
    && echo 'CSV payload with a non-UTF-8 NULL representation round-trips' || echo 'MISMATCH'

# A valid multi-byte UTF-8 NULL representation (here U+2205 EMPTY SET) must not be misdetected.
echo '--- JSONEachPacketString accepts CSV with a valid UTF-8 (multi-byte) NULL representation'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_csv_null_representation=%E2%88%85" \
    -d 'SELECT NULL::Nullable(UInt8) AS x FORMAT CSV' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'CSV (valid UTF-8 NULL representation) accepted: OK'

echo '--- JSONEachPacketString is rejected for TSV with a non-UTF-8 NULL representation'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_tsv_null_representation=%FF" \
    -d 'SELECT NULL::Nullable(UInt8) AS x FORMAT TSV' \
    | grep -o -m1 'is not compatible with the output format TSV'

echo '--- JSONEachPacketString is rejected for CSV with a non-UTF-8 field delimiter'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_csv_delimiter=%FF" \
    -d 'SELECT 1 AS a, 2 AS b FORMAT CSV' \
    | grep -o -m1 'is not compatible with the output format CSV'

echo '--- JSONEachPacketString is rejected for TSV with a non-UTF-8 Bool representation'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&bool_true_representation=%FF" \
    -d 'SELECT true AS b FORMAT TSV' \
    | grep -o -m1 'is not compatible with the output format TSV'

# The presentational formats write the values through the plain text kind, which also uses the `Bool`
# representations verbatim.
echo '--- JSONEachPacketString is rejected for Pretty with a non-UTF-8 Bool representation'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&bool_false_representation=%FF" \
    -d 'SELECT false AS b FORMAT Pretty' \
    | grep -o -m1 'is not compatible with the output format Pretty'

# The `*Strings*` JSON variants embed the plain text form of every value into a JSON string without
# validating UTF-8 by default, so the `Bool` representations leak into the JSON verbatim. With
# `output_format_json_validate_utf8 = 1` the whole-output validating buffer is installed only when some
# column's value type may itself emit invalid UTF-8; a header of clean value types (`Bool`) skips the
# buffer, so the rejection must stay. With a `String` column present, the buffer is installed and
# sanitizes the representation, so the same query is accepted.
echo '--- JSONEachPacketString is rejected for JSONStringsEachRow with a non-UTF-8 Bool representation'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&bool_true_representation=%FF" \
    -d 'SELECT true AS b FORMAT JSONStringsEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONStringsEachRow'

echo '--- JSONEachPacketString is rejected for JSONStringsEachRow with a non-UTF-8 Bool representation even with UTF-8 validation on (clean-typed header installs no validating buffer)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&bool_true_representation=%FF&output_format_json_validate_utf8=1" \
    -d 'SELECT true AS b FORMAT JSONStringsEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONStringsEachRow'

echo '--- JSONEachPacketString accepts JSONStringsEachRow with a non-UTF-8 Bool representation when the validating buffer is installed'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&bool_true_representation=%FF&output_format_json_validate_utf8=1" \
    -d "SELECT true AS b, 'x' AS s FORMAT JSONStringsEachRow" | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONStringsEachRow (validating buffer sanitizes the Bool representation) accepted: OK'

# The non-strings JSON formats write `Bool` values as JSON `true` / `false` and are unaffected by the
# representations.
echo '--- JSONEachPacketString accepts JSONEachRow with a non-UTF-8 Bool representation'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&bool_true_representation=%FF" \
    -d 'SELECT true AS b FORMAT JSONEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONEachRow (Bool as JSON true/false) accepted: OK'

# `TSKV` always writes the column names into the header (`writeAnyEscapedString<'='>`, which escapes
# control characters but does not validate UTF-8), so a non-UTF-8 column name is knowable before any
# row is written and makes the output non-textual, exactly like the `*WithNames*` variants below.
echo '--- JSONEachPacketString is rejected for TSKV with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSKV' \
    | grep -o -m1 'is not compatible with the output format TSKV'

echo '--- EventStream base64-encodes TSKV with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSKV'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSKV' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT TSKV') \
    && echo 'TSKV payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

# The `*WithNames`/`*WithNamesAndTypes` variants of the line-based text formats (`TSV`, `CSV`,
# `CustomSeparated`) write the column names (and data type names) into the header verbatim, so a
# non-UTF-8 column name makes them non-textual as well. The plain variants write no header and are
# unaffected: the column name is not part of the output.
echo '--- JSONEachPacketString is rejected for TSVWithNames with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSVWithNames' \
    | grep -o -m1 'is not compatible with the output format TSVWithNames'

echo '--- EventStream base64-encodes TSVWithNames with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSVWithNames'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSVWithNames' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT TSVWithNames') \
    && echo 'TSVWithNames payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString accepts plain TSV with a non-UTF-8 column name (no header is written)'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT TSV' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'plain TSV (non-UTF-8 column name, no header) accepted: OK'

# A valid multi-byte UTF-8 column name (here `col` followed by U+2713 CHECK MARK) must not be
# misdetected as raw bytes.
echo '--- JSONEachPacketString accepts TSVWithNames with a valid UTF-8 (multi-byte) column name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `col\xE2\x9C\x93` FORMAT TSVWithNames' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'TSVWithNames (valid UTF-8 column name) accepted: OK'

# `Markdown`, `Pretty*`, and `Vertical` also write the column names into the header verbatim (through
# escaping that escapes control characters but does not validate UTF-8, or through `serializeText`), so
# a non-UTF-8 column name is knowable before any row is written and makes the output non-textual, just
# like `TSKV` and the `*WithNames*` variants above. None of these formats write the data type names.
echo '--- JSONEachPacketString is rejected for Markdown with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Markdown' \
    | grep -o -m1 'is not compatible with the output format Markdown'

echo '--- EventStream base64-encodes Markdown with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Markdown'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Markdown' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT Markdown') \
    && echo 'Markdown payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString is rejected for Pretty with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Pretty' \
    | grep -o -m1 'is not compatible with the output format Pretty'

echo '--- EventStream base64-encodes Pretty with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Pretty'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Pretty' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT Pretty') \
    && echo 'Pretty payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString is rejected for Vertical with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Vertical' \
    | grep -o -m1 'is not compatible with the output format Vertical'

echo '--- EventStream base64-encodes Vertical with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Vertical'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT Vertical' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT Vertical') \
    && echo 'Vertical payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

# A valid multi-byte UTF-8 column name (here `col` followed by U+2713 CHECK MARK) must not be
# misdetected as raw bytes for these formats either.
echo '--- JSONEachPacketString accepts Markdown with a valid UTF-8 (multi-byte) column name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `col\xE2\x9C\x93` FORMAT Markdown' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'Markdown (valid UTF-8 column name) accepted: OK'

# `CSVWithNames` (and the CSV-shaped `CustomSeparated*` variants) flatten a Tuple column into its leaf
# fields in the header (dotted names like `t.a`, `t.b`) when
# `output_format_csv_header_serialize_tuple_into_separate_columns` is enabled (the default). A named
# Tuple field with a non-UTF-8 element name therefore ends up in the header even though it never
# appears in the top-level column names, so the raw-bytes gate must validate the actual flattened
# header, not just the top-level block names.
echo '--- JSONEachPacketString is rejected for CSVWithNames with a non-UTF-8 Tuple element name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CSVWithNames' \
    | grep -o -m1 'is not compatible with the output format CSVWithNames'

echo '--- EventStream base64-encodes CSVWithNames with a non-UTF-8 Tuple element name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CSVWithNames'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CSVWithNames' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CSVWithNames') \
    && echo 'CSVWithNames payload with a non-UTF-8 Tuple element name round-trips' || echo 'MISMATCH'

# The gate follows the actual header: with the header flattening disabled the header keeps the single
# top-level Tuple name `t`, which is valid UTF-8, so the same query is accepted.
echo '--- JSONEachPacketString accepts CSVWithNames with a non-UTF-8 Tuple element name when the header is not flattened'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_csv_header_serialize_tuple_into_separate_columns=0" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CSVWithNames' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'CSVWithNames (unflattened header, non-UTF-8 Tuple element name) accepted: OK'

# A valid multi-byte UTF-8 Tuple element name must not be misdetected as raw bytes.
echo '--- JSONEachPacketString accepts CSVWithNames with a valid UTF-8 (multi-byte) Tuple element name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`col\xE2\x9C\x93` UInt8, c UInt8)) AS t FORMAT CSVWithNames' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'CSVWithNames (valid UTF-8 Tuple element name) accepted: OK'

# The matching `CustomSeparated` CSV path flattens the header the same way when the escaping rule is
# `CSV` and the field delimiter is the single character equal to `format_csv_delimiter` (`,`).
echo '--- JSONEachPacketString is rejected for CustomSeparatedWithNames (CSV rule) with a non-UTF-8 Tuple element name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=CSV&format_custom_field_delimiter=," \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CustomSeparatedWithNames' \
    | grep -o -m1 'is not compatible with the output format CustomSeparatedWithNames'

echo '--- EventStream base64-encodes CustomSeparatedWithNames (CSV rule) with a non-UTF-8 Tuple element name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream&format_custom_escaping_rule=CSV&format_custom_field_delimiter=," \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CustomSeparatedWithNames'

# With a non-matching field delimiter the header is not flattened (it keeps the top-level name `t`), so
# the same query is accepted - the gate follows the actual header under the current settings.
echo '--- JSONEachPacketString accepts CustomSeparatedWithNames (CSV rule) with a non-matching delimiter (header not flattened)'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=CSV&format_custom_field_delimiter=|" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CustomSeparatedWithNames' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'CustomSeparatedWithNames (non-matching delimiter, header not flattened) accepted: OK'

# Several JSON output formats write the header-derived names into the output without validating UTF-8
# when `output_format_json_validate_utf8 = 0` (the default): `JSONEachRow` (and its aliases) and
# `JSONColumns` emit the column names as object keys via `makeNamesValidJSONStrings`, the
# `JSONCompactEachRowWithNames*` variants emit a header row of names (and type names), and `GeoJSON`
# emits the property column names as keys. A quoted identifier can contain arbitrary bytes
# (`SELECT 1 AS `a\xFFb``), so a non-UTF-8 name is knowable from the header before the first row and
# makes the framed NDJSON/SSE non-textual, exactly like the text formats above.
echo '--- JSONEachPacketString is rejected for JSONEachRow with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONEachRow'

echo '--- EventStream base64-encodes JSONEachRow with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONEachRow'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONEachRow' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT JSONEachRow') \
    && echo 'JSONEachRow payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

# With UTF-8 validation enabled the JSON writer replaces the invalid bytes, so the output is textual
# and the same query is accepted.
echo '--- JSONEachPacketString accepts JSONEachRow with a non-UTF-8 column name when UTF-8 validation is on'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_validate_utf8=1" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONEachRow (UTF-8 validation on) accepted: OK'

# A valid multi-byte UTF-8 column name (here `col` followed by U+2713 CHECK MARK) must not be
# misdetected as raw bytes.
echo '--- JSONEachPacketString accepts JSONEachRow with a valid UTF-8 (multi-byte) column name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `col\xE2\x9C\x93` FORMAT JSONEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONEachRow (valid UTF-8 column name) accepted: OK'

echo '--- JSONEachPacketString is rejected for JSONColumns with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONColumns' \
    | grep -o -m1 'is not compatible with the output format JSONColumns'

echo '--- JSONEachPacketString is rejected for JSONCompactEachRowWithNames with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONCompactEachRowWithNames' \
    | grep -o -m1 'is not compatible with the output format JSONCompactEachRowWithNames'

# The `WithNamesAndTypes` variant also writes the data type names, so a non-UTF-8 name inside a type
# (here an `Enum` element with arbitrary bytes) is caught the same way.
echo '--- JSONEachPacketString is rejected for JSONCompactEachRowWithNamesAndTypes with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT CAST(1 AS Enum8('x\xFFy' = 1)) AS c FORMAT JSONCompactEachRowWithNamesAndTypes" \
    | grep -o -m1 'is not compatible with the output format JSONCompactEachRowWithNamesAndTypes'

# The plain `JSONCompactEachRow` writes no header row, so the non-UTF-8 name is not part of the output
# and the query is accepted.
echo '--- JSONEachPacketString accepts plain JSONCompactEachRow with a non-UTF-8 column name (no header is written)'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONCompactEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'plain JSONCompactEachRow (non-UTF-8 column name, no header) accepted: OK'

echo '--- JSONEachPacketString is rejected for GeoJSON with a non-UTF-8 property column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT (0, 0)::Point AS g, 1 AS `p\xFFq` FORMAT GeoJSON' \
    | grep -o -m1 'is not compatible with the output format GeoJSON'

# `JSONObjectEachRow` inherits the `JSONEachRow` header-key path, so a non-UTF-8 column name is
# detected the same way.
echo '--- JSONEachPacketString is rejected for JSONObjectEachRow with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONObjectEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONObjectEachRow'

echo '--- EventStream base64-encodes JSONObjectEachRow with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONObjectEachRow'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT JSONObjectEachRow' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | while IFS= read -r payload; do printf '%s' "$payload" | base64 -d; done \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT 1 AS `a\xFFb` FORMAT JSONObjectEachRow') \
    && echo 'JSONObjectEachRow payload with a non-UTF-8 column name round-trips' || echo 'MISMATCH'

# The column selected by `format_json_object_each_row_column_for_object_name` is not emitted as an
# inner object key - its values become the outer object names, and they are written verbatim
# (`JSONUtils::writeCompactObjectStart` emits the title with `writeCString`: no escaping, no UTF-8
# validation). An arbitrary `String` value therefore makes the whole output non-textual, and that is
# data-dependent, not knowable from the header - so the check fails close whenever such a column is
# selected, even when every name in the header is plain ASCII.
echo '--- JSONEachPacketString is rejected for JSONObjectEachRow with an object-name column'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_json_object_each_row_column_for_object_name=name_col" \
    -d 'SELECT '\''k'\'' AS name_col, 1 AS v FORMAT JSONObjectEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONObjectEachRow'

# The value below contains a double quote, so the plain output is malformed JSON: `{"a"b": {"v": 1}}`.
# Under `EventStream` it goes through a base64 payload and round-trips byte-exactly.
echo '--- EventStream base64-encodes JSONObjectEachRow with an object-name column'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream&format_json_object_each_row_column_for_object_name=name_col" \
    -d 'SELECT '\''a"b'\'' AS name_col, 1 AS v FORMAT JSONObjectEachRow'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&format_json_object_each_row_column_for_object_name=name_col${SINGLE_BLOCK}" \
    -d 'SELECT '\''a"b'\'' AS name_col, 1 AS v FORMAT JSONObjectEachRow' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | while IFS= read -r payload; do printf '%s' "$payload" | base64 -d; done \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&format_json_object_each_row_column_for_object_name=name_col" -d 'SELECT '\''a"b'\'' AS name_col, 1 AS v FORMAT JSONObjectEachRow') \
    && echo 'JSONObjectEachRow payload with an unescaped object name round-trips' || echo 'MISMATCH'

# Without an object-name column the object names are synthesized as `row_N`, which is always textual,
# so only the header names decide - a plain-ASCII header is accepted.
echo '--- JSONEachPacketString accepts JSONObjectEachRow without an object-name column'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT '\''k'\'' AS name_col, 1 AS v FORMAT JSONObjectEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONObjectEachRow (synthesized row_N object names) accepted: OK'

# The full-document JSON formats (`JSON`, `JSONStrings`, `JSONCompact`, `JSONCompactStrings`,
# `JSONColumnsWithMetadata`) serialize the column type names into the `meta.type` fields. These
# formats always request UTF-8 validation for the column names, but the `meta.type` strings are only
# routed through the validating buffer when at least one column's value type may itself emit invalid
# UTF-8. When every value type is guaranteed UTF-8 (here two `UInt8` tuple elements), the validating
# buffer is skipped, so a non-UTF-8 named `Tuple` element leaks into `meta.type` verbatim. It is
# knowable from the header, so the text framings reject or base64-encode the output.
echo '--- JSONEachPacketString is rejected for JSON with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSON' \
    | grep -o -m1 'is not compatible with the output format JSON,'

echo '--- EventStream base64-encodes JSON with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSON'
# `FORMAT JSON` embeds a non-deterministic `statistics.elapsed` timing field, so disable statistics to
# keep the byte-exact round-trip comparison stable.
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&output_format_write_statistics=0${SINGLE_BLOCK}" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSON' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | while IFS= read -r payload; do printf '%s' "$payload" | base64 -d; done \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&output_format_write_statistics=0" -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSON') \
    && echo 'JSON payload with a non-UTF-8 type name round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString is rejected for JSONStrings with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONStrings' \
    | grep -o -m1 'is not compatible with the output format JSONStrings,'

echo '--- JSONEachPacketString is rejected for JSONCompact with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONCompact' \
    | grep -o -m1 'is not compatible with the output format JSONCompact,'

echo '--- JSONEachPacketString is rejected for JSONCompactStrings with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONCompactStrings' \
    | grep -o -m1 'is not compatible with the output format JSONCompactStrings,'

echo '--- JSONEachPacketString is rejected for JSONColumnsWithMetadata with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONColumnsWithMetadata' \
    | grep -o -m1 'is not compatible with the output format JSONColumnsWithMetadata,'

# A valid multi-byte UTF-8 type name (a tuple element named `col` followed by U+2713 CHECK MARK) must
# not be misdetected as raw bytes.
echo '--- JSONEachPacketString accepts JSON with a valid UTF-8 (multi-byte) type name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`col\xE2\x9C\x93` UInt8, c UInt8)) AS t FORMAT JSON' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSON (valid UTF-8 type name) accepted: OK'

# When a value type may itself emit invalid UTF-8 (here a `String` tuple element), the validating
# buffer is installed and also validates the `meta.type` strings, so a non-UTF-8 type name is replaced
# and the output is textual and accepted.
echo '--- JSONEachPacketString accepts JSON with a non-UTF-8 type name when a value type is validated'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT CAST((1, 'x') AS Tuple(\`a\xFFb\` UInt8, c String)) AS t FORMAT JSON" | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSON (value type validated, meta.type replaced) accepted: OK'

# `XML` serializes the column names and type names into `<name>` / `<type>` elements through XML
# escaping only, which does not validate UTF-8, and its UTF-8 validation buffer is installed only
# when some column's value type may itself emit invalid UTF-8 - the same carrier as the
# full-document JSON formats above.
echo '--- JSONEachPacketString is rejected for XML with a non-UTF-8 column name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `a\xFFb` FORMAT XML' \
    | grep -o -m1 'is not compatible with the output format XML'

echo '--- JSONEachPacketString is rejected for XML with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT XML' \
    | grep -o -m1 'is not compatible with the output format XML'

echo '--- EventStream base64-encodes XML with a non-UTF-8 type name'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT XML'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream&output_format_write_statistics=0${SINGLE_BLOCK}" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT XML' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | while IFS= read -r payload; do printf '%s' "$payload" | base64 -d; done \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}&output_format_write_statistics=0" -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT XML') \
    && echo 'XML payload with a non-UTF-8 type name round-trips' || echo 'MISMATCH'

echo '--- JSONEachPacketString accepts XML with a valid UTF-8 (multi-byte) column name'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT 1 AS `col\xE2\x9C\x93` FORMAT XML' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'XML (valid UTF-8 column name) accepted: OK'

# When a value type may itself emit invalid UTF-8 (here a `String` column), the validating buffer is
# installed and also validates the `<name>` / `<type>` metadata strings, so the output is accepted.
echo '--- JSONEachPacketString accepts XML with a non-UTF-8 column name when a value type is validated'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT 'x' AS \`a\xFFb\` FORMAT XML" | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'XML (value type validated, metadata replaced) accepted: OK'

# Formats behind the UTF-8 validation adaptor hold formatted bytes in the adaptor's buffer until a
# flush. They must be drained into the framing payload at every packet boundary: otherwise the main
# rows would surface only at a later boundary and the totals / extremes bytes would be mislabeled as
# `data` packets of the next boundary. `FORMAT JSON` installs the validating buffer here because of
# the `String` key column, and the packet kinds and contents below pin the correct attribution.
# The key is a non-injective function of `number` on purpose: an injective one (for example
# `toString(intDiv(number, 2))`) is eliminated from `GROUP BY` in favor of its argument, which
# changes the key value in the totals row (the key expression recomputes the default argument into
# '0' instead of the `String` empty default). A conditional with string literals (for example
# `if(number < 2, '0', '1')`) does not work either: `optimize_if_transform_strings_to_enum`
# rewrites it to an `Enum`, whose default (the first value, '0') again changes the totals row.
echo '--- format-owned UTF-8 validation buffers are drained at packet boundaries (JSON with totals and extremes)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&extremes=1&output_format_write_statistics=0${SINGLE_BLOCK}" \
    -d "SELECT substring(toString(intDiv(number, 2)), 1, 1) AS k, count() AS c FROM numbers(4) GROUP BY k WITH TOTALS ORDER BY k FORMAT JSON" \
    | grep -v -e '"packet":"progress"' -e '"packet":"profile_events"'

# A runtime failure after the real framed formatter has already been created must not emit the
# format's empty skeleton (or its suffix) as a `data` packet before the terminal `exception` packet:
# once the exception recovery records the exception on the framing (`IFramingFormat::setException`),
# the output format contributes no more payload bytes (see `IOutputFormat::finalizeUnlocked`).
echo '--- a runtime failure with a framed formatter carries no data packet (FORMAT JSON, streaming)'
response=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d "SELECT throwIf(number = 0) FROM numbers(1) FORMAT JSON")
echo "data packets: $(echo "$response" | grep -c '"packet":"data"')"
echo "exception packets: $(echo "$response" | grep -c '"packet":"exception"')"

echo '--- a runtime failure with a framed formatter carries no data packet (FORMAT JSON, wait_end_of_query)'
response=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&http_wait_end_of_query=1&framing_output_format=JSONEachPacketString" \
    -d "SELECT throwIf(number = 0) FROM numbers(1) FORMAT JSON")
echo "data packets: $(echo "$response" | grep -c '"packet":"data"')"
echo "exception packets: $(echo "$response" | grep -c '"packet":"exception"')"

# When some data was already streamed before the failure, the payload stays truncated at the failure
# point: the format's suffix (for `FORMAT JSON`, the trailing `"rows": N }`) is not emitted, and the
# `exception` packet is terminal.
echo '--- a mid-stream runtime failure truncates the payload: data streamed, no suffix, exception last'
response=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&max_block_size=10&max_threads=1&output_format_write_statistics=0" \
    -d "SELECT throwIf(number = 25) FROM numbers(100) FORMAT JSON")
echo "data packets seen: $(( $(echo "$response" | grep -c '"packet":"data"') >= 1 ))"
echo "suffix leaked: $(echo "$response" | grep -c '\\"rows\\"')"
echo "exception is last: $(echo "$response" | tail -n 1 | grep -c '"packet":"exception"')"

# The JSON row values can synthesize further object keys from named `Tuple` element names: when
# `output_format_json_named_tuples_as_objects = 1` (the default), `SerializationTuple` writes the
# element names as JSON keys - verbatim, with no UTF-8 validation of its own. A backquoted element
# name can contain arbitrary bytes, and `DataTypeTuple` does not account for the element names when
# the formats decide whether to install the whole-output UTF-8 validating buffer, so such keys are
# not sanitized even with `output_format_json_validate_utf8 = 1` unless some column's value type may
# itself emit invalid UTF-8. The element names are knowable from the header (recursively, through
# `Array`, `Map`, nested `Tuple`, etc.), so the text framings reject or base64-encode accordingly.
echo '--- JSONEachPacketString is rejected for JSONEachRow with a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONEachRow'

echo '--- JSONEachPacketString is rejected for a non-UTF-8 named Tuple element nested in an Array'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST([(1, 2)] AS Array(Tuple(`a\xFFb` UInt8, c UInt8))) AS t FORMAT JSONEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONEachRow'

echo '--- EventStream base64-encodes JSONEachRow with a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{content_type}\n' "${URL}&framing_output_format=EventStream" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONEachRow'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=EventStream${SINGLE_BLOCK}" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONEachRow' \
    | awk '/^event: data$/ { getline; sub(/^data: /, ""); print }' | base64 -d \
    | cmp -s - <(${CLICKHOUSE_CURL} -sS "${URL}" -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONEachRow') \
    && echo 'JSONEachRow payload with a non-UTF-8 named Tuple element round-trips' || echo 'MISMATCH'

# When named tuples are not written as objects, the element names are not emitted at all.
echo '--- JSONEachPacketString accepts a non-UTF-8 named Tuple element when named tuples are not written as objects'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_named_tuples_as_objects=0" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONEachRow (named tuples as arrays) accepted: OK'

# UTF-8 validation sanitizes these keys only via the whole-output validating buffer, which is
# installed only when some column's value type may itself emit invalid UTF-8. With only clean value
# types the buffer is skipped and the keys would leak verbatim, so the query is still rejected;
# adding a `String` element installs the buffer and the query is accepted.
echo '--- JSONEachPacketString still rejects a non-UTF-8 named Tuple element with UTF-8 validation on (clean value types)'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_validate_utf8=1" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONEachRow'

echo '--- JSONEachPacketString accepts a non-UTF-8 named Tuple element with UTF-8 validation on and a String element'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_validate_utf8=1" \
    -d $'SELECT CAST((1, \'s\') AS Tuple(`a\\xFFb` UInt8, c String)) AS t FORMAT JSONEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONEachRow (UTF-8 validation on, String element) accepted: OK'

# A valid multi-byte UTF-8 element name (here `e` followed by U+2713 CHECK MARK) must not be
# misdetected as raw bytes.
echo '--- JSONEachPacketString accepts a valid UTF-8 (multi-byte) named Tuple element'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`e\xE2\x9C\x93` UInt8, c UInt8)) AS t FORMAT JSONEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONEachRow (valid UTF-8 element name) accepted: OK'

# Plain `JSONCompactEachRow` and `JSONCompactColumns` write no column names, but their values still
# synthesize object keys from named `Tuple` elements. The `Strings` variants write a `Tuple` value in
# its plain text form, which carries no element names, so they stay accepted.
echo '--- JSONEachPacketString is rejected for plain JSONCompactEachRow with a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONCompactEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONCompactEachRow'

echo '--- JSONEachPacketString accepts JSONStringsEachRow with a non-UTF-8 named Tuple element'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONStringsEachRow' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSONStringsEachRow accepted: OK'

echo '--- JSONEachPacketString is rejected for JSONCompactColumns with a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONCompactColumns' \
    | grep -o -m1 'is not compatible with the output format JSONCompactColumns'

echo '--- JSONEachPacketString is rejected for JSONObjectEachRow with a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT JSONObjectEachRow' \
    | grep -o -m1 'is not compatible with the output format JSONObjectEachRow'

# `GeoJSON` forces named tuples to be written as objects only when a lone object-like `properties`
# column is emitted directly as the `properties` object; ordinary property columns follow
# `output_format_json_named_tuples_as_objects`.
echo '--- JSONEachPacketString is rejected for GeoJSON with a non-UTF-8 named Tuple element in a direct properties column'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_named_tuples_as_objects=0" \
    -d 'SELECT (0, 0)::Point AS g, CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS properties FORMAT GeoJSON' \
    | grep -o -m1 'is not compatible with the output format GeoJSON'

echo '--- JSONEachPacketString is rejected for GeoJSON with a non-UTF-8 named Tuple element in an ordinary property column written as an object'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_named_tuples_as_objects=1" \
    -d 'SELECT (0, 0)::Point AS g, CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT GeoJSON' \
    | grep -o -m1 'is not compatible with the output format GeoJSON'

# With `output_format_json_named_tuples_as_objects = 0` an ordinary property column serializes a named
# `Tuple` as an array, so no element names reach the payload and the text framing stays available.
echo '--- JSONEachPacketString accepts GeoJSON with a non-UTF-8 named Tuple element in an ordinary property column written as an array'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_named_tuples_as_objects=0" \
    -d 'SELECT (0, 0)::Point AS g, CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT GeoJSON' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'GeoJSON array-mode tuple property accepted: OK'

# The `JSON` escaping rule of `CustomSeparated` serializes the values via the same JSON path, and the
# format installs no UTF-8 validating buffer at all.
echo '--- JSONEachPacketString is rejected for CustomSeparated with the JSON escaping rule and a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&format_custom_escaping_rule=JSON" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT CustomSeparated' \
    | grep -o -m1 'is not compatible with the output format CustomSeparated'

# `Pretty` (and its variants) renders a named `Tuple` through the pretty JSON serialization
# (`output_format_pretty_named_tuples_as_json`, on by default, together with
# `output_format_json_named_tuples_as_objects`), which writes the element names as JSON object
# keys - verbatim, and `Pretty` installs no UTF-8 validating buffer at all. The element names are
# knowable from the header (recursively: a nested `Tuple` reaches the same serialization through
# the plain text kind), so the text framings reject accordingly.
echo '--- JSONEachPacketString is rejected for Pretty with a non-UTF-8 named Tuple element'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT Pretty' \
    | grep -o -m1 'is not compatible with the output format Pretty'

echo '--- JSONEachPacketString is rejected for PrettyCompact with a non-UTF-8 named Tuple element nested in an Array'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST([(1, 2)] AS Array(Tuple(`a\xFFb` UInt8, c UInt8))) AS t FORMAT PrettyCompact' \
    | grep -o -m1 'is not compatible with the output format PrettyCompact'

# Only turning off both `output_format_pretty_named_tuples_as_json` (the JSON-object rendering
# inside a cell, which `SerializationTuple::serializeText` requires) and
# `output_format_pretty_named_tuples_as_subcolumns` (the element names written in the header as
# subcolumn names) makes the output fall back to the plain text form that carries no element names.
echo '--- JSONEachPacketString accepts Pretty with a non-UTF-8 named Tuple element when both pretty named-tuple renderings are off'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_pretty_named_tuples_as_json=0&output_format_pretty_named_tuples_as_subcolumns=0" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT Pretty' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'Pretty (named tuples in the plain text form) accepted: OK'

# With the subcolumns display on, the element names are written verbatim in the header even when
# the JSON-object rendering is off - the query must still be rejected.
echo '--- JSONEachPacketString still rejects Pretty with a non-UTF-8 named Tuple element written as subcolumn names'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_pretty_named_tuples_as_json=0" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT Pretty' \
    | grep -o -m1 'is not compatible with the output format Pretty'

# The subcolumns display only splits bare named `Tuple` columns (see `flattenColumn`), so the element
# names of a `Tuple` wrapped in an `Array` or a `Map` never reach the header. With
# the JSON-object rendering inside a cell off, such a query carries no element names at all and must be
# accepted - the raw-bytes checker mirrors the same splitting predicate.
echo '--- JSONEachPacketString accepts PrettyCompact with a non-UTF-8 named Tuple element inside an Array when the JSON rendering is off'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_pretty_named_tuples_as_json=0" \
    -d 'SELECT CAST([(1, 2)] AS Array(Tuple(`a\xFFb` UInt8, c UInt8))) AS t FORMAT PrettyCompact' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'PrettyCompact (Array of named tuples, no element names written) accepted: OK'

echo '--- JSONEachPacketString accepts Pretty with a non-UTF-8 named Tuple element inside a Map when the JSON rendering is off'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_pretty_named_tuples_as_json=0" \
    -d 'SELECT map(1, (1, 2))::Map(UInt8, Tuple(`a\xFFb` UInt8, c UInt8)) AS m FORMAT Pretty' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'Pretty (named tuple inside a Map, no element names written) accepted: OK'

# A named `Tuple` nested inside a bare named `Tuple` is split recursively, so its element names do
# reach the header and the query must still be rejected.
echo '--- JSONEachPacketString still rejects Pretty with a non-UTF-8 element of a nested named Tuple written as subcolumn names'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_pretty_named_tuples_as_json=0" \
    -d 'SELECT CAST((1, (2, 3)) AS Tuple(x UInt8, y Tuple(`a\xFFb` UInt8, c UInt8))) AS t FORMAT Pretty' \
    | grep -o -m1 'is not compatible with the output format Pretty'

# `Pretty` resets the JSON sub-settings to their defaults in its constructor, so
# `output_format_json_named_tuples_as_objects = 0` does NOT turn the element names off there - the
# query must still be rejected (the checker mirrors that reset).
echo '--- JSONEachPacketString still rejects Pretty with a non-UTF-8 named Tuple element when named tuples are not written as objects'
${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString&output_format_json_named_tuples_as_objects=0" \
    -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT Pretty' \
    | grep -o -m1 'is not compatible with the output format Pretty'

echo '--- JSONEachPacketString accepts Pretty with a valid UTF-8 (multi-byte) named Tuple element'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d 'SELECT CAST((1, 2) AS Tuple(`e\xE2\x9C\x93` UInt8, c UInt8)) AS t FORMAT Pretty' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'Pretty (valid UTF-8 element name) accepted: OK'

# The full-document JSON formats (`JSON`, `JSONCompact`, `JSONColumnsWithMetadata`) reject a
# non-UTF-8 named `Tuple` element name through their `meta.type` check: the type name embeds the
# backquoted element name verbatim (see `metadataTypeNamesMayProduceRawBytesInJSON`). When some
# value type may itself emit invalid UTF-8, these formats install the whole-output validating
# buffer instead (they always request UTF-8 validation), which sanitizes the synthesized keys
# together with the `meta.type` strings, so such a header stays accepted.
for format in JSON JSONCompact JSONColumnsWithMetadata
do
    echo "--- JSONEachPacketString is rejected for ${format} with a non-UTF-8 named Tuple element"
    ${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
        -d 'SELECT CAST((1, 2) AS Tuple(`a\xFFb` UInt8, c UInt8)) AS t FORMAT '"${format}" \
        | grep -o -m1 "is not compatible with the output format ${format}"
done

echo '--- JSONEachPacketString accepts JSON with a non-UTF-8 named Tuple element and a String element'
data_packets=$(${CLICKHOUSE_CURL} -sS "${URL}&framing_output_format=JSONEachPacketString" \
    -d $'SELECT CAST((1, \'s\') AS Tuple(`a\\xFFb` UInt8, c String)) AS t FORMAT JSON' | grep -c '"packet":"data"')
[ "$data_packets" -ge 1 ] && echo 'JSON (validating buffer installed) accepted: OK'

# The framed response sends its headers only after the query-finish logging, so `X-ClickHouse-Summary` must
# still carry the final counters exactly once: the same values as the final `progress` packet.
summary_headers=$(mktemp "$CLICKHOUSE_TMP/04512_summary_headers_XXXXXX")
summary_body=$(mktemp "$CLICKHOUSE_TMP/04512_summary_body_XXXXXX")
SUMMARY_URL="${CLICKHOUSE_URL}&http_wait_end_of_query=1&framing_output_format=JSONEachPacketString"

summary_matches_final_packet() {
    python3 - "$summary_headers" "$summary_body" <<'PY'
import json, sys
summary = None
with open(sys.argv[1]) as f:
    for line in f:
        name, _, value = line.partition(':')
        if name.strip().lower() == 'x-clickhouse-summary':
            summary = json.loads(value)
with open(sys.argv[2]) as f:
    packets = [json.loads(line) for line in f if line.strip()]
last = packets[-1]
print('last packet:', last['packet'])
final = last.get('progress', {})
for key in ('result_rows', 'result_bytes', 'memory_usage'):
    if summary.get(key) == final.get(key):
        print(f'{key}: OK')
    else:
        print(f'{key}: MISMATCH {summary.get(key)} {final.get(key)}')
if int(final.get('memory_usage', 0)) > 0:
    print('memory_usage present: OK')
print('final result_rows:', final.get('result_rows'))
PY
}

echo '--- X-ClickHouse-Summary matches the final progress packet (framed SELECT)'
${CLICKHOUSE_CURL} -sS -D "$summary_headers" "${SUMMARY_URL}" \
    -d "SELECT number FROM numbers(100000) GROUP BY number ORDER BY number LIMIT 3 FORMAT JSONEachRow" > "$summary_body"
summary_matches_final_packet

echo '--- X-ClickHouse-Summary matches the final progress packet (framed INSERT)'
${CLICKHOUSE_CLIENT} -q "CREATE TABLE framing_summary_insert (n UInt64) ENGINE = Memory"
${CLICKHOUSE_CURL} -sS -D "$summary_headers" "${SUMMARY_URL}" \
    -d "INSERT INTO framing_summary_insert SELECT number FROM numbers(10)" > "$summary_body"
summary_matches_final_packet
${CLICKHOUSE_CLIENT} -q "DROP TABLE framing_summary_insert"

echo '--- X-ClickHouse-Summary matches the final progress packet (framed query rewritten into an internal query)'
${CLICKHOUSE_CURL} -sS -D "$summary_headers" "${SUMMARY_URL}" \
    -d "SHOW TABLES FROM system LIKE 'one' FORMAT JSONEachRow" > "$summary_body"
summary_matches_final_packet

rm -f "$summary_headers" "$summary_body"
