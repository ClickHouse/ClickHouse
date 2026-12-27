#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The text of the `Chart` format (`chart_output = 'unicode'`) is valid UTF-8, so it can be sent with a framing format
# that embeds the output as text (`JSONEachPacketString`). Whether the output is text is decided by the settings
# of the query, the same way as the content type of the response. The image is not text by its content type:
# it needs a framing format for arbitrary bytes.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&output_format_parallel_formatting=0&output_format_pretty_color=0&chart_text_width=30&chart_text_height=6"
QUERY="SELECT number AS x, number AS y FROM numbers(2) FORMAT Chart"

# The HTTP status and what is in the packets: the output of the format, or what the exception says.
# The first argument tells how the output is written in a packet: `text` or `base64`.
function request()
{
    local payload=$1
    shift
    ${CLICKHOUSE_CURL} -sS -w 'HTTP %{http_code}\n' "$@" | python3 -c "
import base64
import json
import sys

output = b''
for line in sys.stdin.buffer.read().decode().split('\n'):
    if line.startswith('HTTP '):
        print(line)
    elif line:
        packet = json.loads(line)
        if packet['packet'] == 'data':
            output += base64.b64decode(packet['data']) if sys.argv[1] == 'base64' else packet['data'].encode()
        elif packet['packet'] == 'exception':
            message = packet['exception']
            print('exception: BAD_ARGUMENTS:', '(BAD_ARGUMENTS)' in message, '| names the other framing format:', 'JSONEachPacketBase64' in message)

text = output.decode()
if text.startswith('<svg '):
    print('an image:', text[:4])
else:
    sys.stdout.write(text)
" "$payload"
}

echo '-- the text, chosen in the query'
request text "${URL}&framing_output_format=JSONEachPacketString" -d "$QUERY SETTINGS chart_output = 'unicode'"

echo '-- the text, chosen in the URL'
request text "${URL}&framing_output_format=JSONEachPacketString&chart_output=unicode" -d "$QUERY"

echo '-- the image is not text'
request text "${URL}&framing_output_format=JSONEachPacketString" -d "$QUERY"
request text "${URL}&framing_output_format=JSONEachPacketString&chart_output=unicode" -d "$QUERY SETTINGS chart_output = 'svg'"

echo '-- both in a framing format for arbitrary bytes'
request base64 "${URL}&framing_output_format=JSONEachPacketBase64" -d "$QUERY"
request base64 "${URL}&framing_output_format=JSONEachPacketBase64" -d "$QUERY SETTINGS chart_output = 'unicode'"
