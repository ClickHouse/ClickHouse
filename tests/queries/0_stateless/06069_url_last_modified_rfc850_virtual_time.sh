#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the headers under test come from a python HTTP server the test starts itself

# RFC 9110 (section 5.6.7) keeps three date formats for HTTP header fields. The second one is the
# obsolete RFC 850 format, `Sunday, 06-Nov-94 08:49:37 GMT`: a long weekday name, `, `, then a
# two-digit day, a three-letter month and a two-digit year joined by `-`, a space, the time of day,
# a space and `GMT`. `tryParseRFC850Date` (src/IO/parseHTTPDate.cpp) accepts exactly that shape and
# rejects every other one, and what it makes of the `Last-Modified` header of a URL read is the
# virtual column `_time` of the storage: the parsed point in time, or NULL when no format of the
# three parsed the header.
#
# The mock below answers every path with the same one-row body and one `Last-Modified` per case:
# the well-formed header, and then one header per requirement of the format, each breaking that
# requirement alone and keeping the length that makes the other two formats reject the header. The
# two-digit year is resolved in the 100-year window around the time of the read: the result is at
# most 50 years away from it. So the well-formed header, which is the RFC example, is
# 1994-11-06 08:49:37 UTC until 2044 and 2094-11-06 08:49:37 UTC after that.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_PIPE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_PIPE"
mkfifo "$PORT_PIPE"

# The mock binds port 0 and reports the port through the pipe, so copies of the test do not collide.
# Not `ThreadingHTTPServer`: it looks up the host name of its address, which is slow in some builds.
python3 - > "$PORT_PIPE" <<'MOCK' &
from http.server import BaseHTTPRequestHandler
from socketserver import ThreadingTCPServer

DATES = {
    "well_formed": "Sunday, 06-Nov-94 08:49:37 GMT",
    "no_comma": "Sunday; 06-Nov-94 08:49:37 GMT",
    "no_day_dash": "Sunday, 06+Nov-94 08:49:37 GMT",
    "no_year_dash": "Sunday, 06-Nov+94 08:49:37 GMT",
    "no_time_space": "Sunday, 06-Nov-94+08:49:37 GMT",
    "no_zone_space": "Sunday, 06-Nov-94 08:49:37+GMT",
    "not_gmt": "Sunday, 06-Nov-94 08:49:37 UTC",
    "bad_month": "Sunday, 06-Xxx-94 08:49:37 GMT",
    "bad_day": "Sunday, x6-Nov-94 08:49:37 GMT",
    "bad_year": "Sunday, 06-Nov-x4 08:49:37 GMT",
    "bad_hour": "Sunday, 06-Nov-94 99:49:37 GMT",
}
BODY = b"1\n"


class Handler(BaseHTTPRequestHandler):
    def answer(self, with_body):
        case = self.path.split("?")[0].strip("/")
        if case not in DATES:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/tab-separated-values")
        self.send_header("Content-Length", str(len(BODY)))
        # No ranged request: the whole body arrives with the headers of the case.
        self.send_header("Accept-Ranges", "none")
        self.send_header("Last-Modified", DATES[case])
        self.end_headers()
        if with_body:
            self.wfile.write(BODY)

    def do_HEAD(self):
        self.answer(False)

    def do_GET(self):
        self.answer(True)

    def log_message(self, *args):
        pass


server = ThreadingTCPServer(("127.0.0.1", 0), Handler)
server.daemon_threads = True
server.handle_error = lambda *args: None  # a client that gave up must not write to stderr
print(server.server_address[1], flush=True)
server.serve_forever()
MOCK
MOCK_PID=$!
trap 'kill "$MOCK_PID" 2>/dev/null; rm -f "$PORT_PIPE"' EXIT
read -r -t 60 PORT < "$PORT_PIPE"
U="http://127.0.0.1:${PORT}"

# The well-formed header is checked by what does not depend on the date of the run: the fields as
# they were parsed, without the century, and the century by the rule of the window. A point in time
# written into the reference would be right only until 2044.
QUERY="SELECT 'well_formed', x, formatDateTime(_time, '%y-%m-%d %H:%i:%S', 'UTC'),
    _time > toDateTime64(now(), 0) - INTERVAL 50 YEAR AND _time <= toDateTime64(now(), 0) + INTERVAL 50 YEAR
    FROM url('${U}/well_formed', TSV, 'x UInt8');"

# `toUnixTimestamp` reports the parsed point in time itself, so the answer does not depend on the
# timezone of the session. The structure is given, so nothing but the read requests the header.
for case_name in no_comma no_day_dash no_year_dash no_time_space no_zone_space \
                 not_gmt bad_month bad_day bad_year bad_hour
do
    QUERY+="SELECT '${case_name}', x, toUnixTimestamp(_time) FROM url('${U}/${case_name}', TSV, 'x UInt8');"
done

${CLICKHOUSE_CLIENT} -q "${QUERY}"
