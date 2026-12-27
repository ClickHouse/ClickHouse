#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts a further server process, which the fast test image does not carry.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `proxy1` layer of a protocol stack (`protocols` in the server configuration, as in
# tests/integration/test_composable_protocols) reads one PROXY protocol v1 header before the layer
# below it takes the connection: `PROXY`, the protocol, two addresses and two ports, separated by
# single spaces and ended by CRLF, or `PROXY UNKNOWN` ended by CRLF right there (section 2.1 of the
# document the layer cites, http://www.haproxy.org/download/1.8/doc/proxy-protocol.txt). A header it
# accepts leaves the connection to the native protocol, which answers the query that follows it; one
# it rejects makes the server close it. `tcp_with_proxy_port` (01601_proxy_protocol.sh) has a parser
# of its own, so only a `proxy1` stack reaches this one. Each header below decides one condition of
# it and is either allowed by the document and accepted, or disallowed; where its only fault is a
# protocol name outside the three named, or one field longer than allowed, the rest is well formed
# and ends in CRLF: were that list open, or that limit a character wider, it would be accepted. A
# `PROXY UNKNOWN` header with anything between the word and the CRLF is wrongly rejected, which is
# tracked as https://github.com/ClickHouse/ClickHouse/issues/139337 and not asserted here.

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_proxy1_header"
rm -rf "$work" && mkdir -p "$work"
touch "$work/server.log"   # the waiting loop below reads the log from the first moment on

pid=""
cleanup() { [ -n "$pid" ] && kill "$pid" 2>/dev/null; wait 2>/dev/null; rm -rf "$work"; }
trap cleanup EXIT

# `<port>0</port>` leaves the port to the OS, so copies of this test do not collide on one; the
# `native` layer carries no port of its own and only serves as the layer below `proxy1`.
cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$work/server.log</log><errorlog>$work/server.err.log</errorlog><console>0</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <path>$work/data/</path><tmp_path>$work/data/tmp/</tmp_path><user_files_path>$work/data/user_files/</user_files_path>
    <protocols>
        <native><type>tcp</type></native>
        <proxy_native><type>proxy1</type><impl>native</impl><host>127.0.0.1</host><port>0</port><description>PROXYv1 over native protocol</description></proxy_native>
    </protocols>
    <users><default><password></password><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></default></users>
    <profiles><default/></profiles><quotas><default/></quotas>
</clickhouse>
EOF

# The layer takes the receive timeout of the connection from the server's `receive_timeout`, pinned.
$CLICKHOUSE_BINARY server --config-file="$work/config.xml" -- --profiles.default.receive_timeout=10 > "$work/stdout.log" 2>&1 &
pid=$!

python3 - "$work/server.log" <<'EOF'
import re, socket, sys, time

LOG = sys.argv[1]               # the log of the server, which names the port of the listener
MARK = b"Hello, world"
# A recorded session of the native protocol, as in 01601_proxy_protocol.sh: the hello of a client
# and `SELECT 'Hello, world'`.
SESSION = (b"\0\21ClickHouse client\24\r\253\251\3\0\7default\0\4\1\0\1\0\0\t0.0.0.0:0\1\tmilovidov"
           b"\21milovidov-desktop\nClickHouse\24\r\253\251\3\0\1\0\0\0\2\1\25SELECT 'Hello, world'"
           b"\2\0\247\203\254l\325\\z|\265\254F\275\333\206\342\24\202\24\0\0\0\n\0\0\0\240\1\0\2"
           b"\377\377\377\377\0\0\0")
LONG = b"1.2.3.4" + b"5" * 33   # 40 characters: one more than an address of the header may have
LIMIT = 4096                    # of the answer that is read back, which only has to hold the value
STEP = 1.0 / 50                 # between two reads of the log below, which waits for a condition

def listening_port():
    """The port the OS gave to the `proxy1` listener, from the line the server logs about it."""
    deadline = time.time() + 60
    while time.time() < deadline:
        log = open(LOG, "rb").read().decode("utf-8", "replace")
        found = re.search(r"PROXYv1 over native protocol: 127\.0\.0\.1:([0-9]+)", log)
        if found:
            return int(found.group(1))
        time.sleep(STEP)
    raise RuntimeError("the server did not start the proxy1 listener")

def through(port, header):
    """What a client gets when it sends `header` and then the recorded session."""
    sock = socket.create_connection(("127.0.0.1", port), 60)
    sock.settimeout(60)
    answer = b""
    try:
        sock.sendall(header + SESSION)
        while MARK not in answer and len(answer) < LIMIT:
            part = sock.recv(LIMIT)
            if not part:
                break
            answer += part
    except (ConnectionResetError, BrokenPipeError):
        pass                    # the server closes the connection on a violation of the protocol
    finally:
        sock.close()
    return MARK.decode() if MARK in answer else "closed"

HEADERS = [
    b"PROXYY ",                                 # no delimiter among the first six characters
    b"HELLO ",                                  # another word than PROXY
    b"PROXY\r\n",                               # the line ends after PROXY
    b"PROXY TCP4XXXX ",                         # eight characters where the protocol belongs
    b"PROXY FOO 1.1.1.1 2.2.2.2 11 22\r\n",     # only the protocol is not one of the three
    b"PROXY TCP6 ::1 ::1 11 22\r\n",            # TCP6: the address is taken in brackets
    b"PROXY UNKNOWN\r\n",                       # UNKNOWN: the addresses stay unknown
    b"PROXY TCP4\r\n",                          # the line ends after the protocol
    b"PROXY TCP4 \r\n",                         # the line ends where the source address belongs
    b"PROXY TCP4 " + LONG + b" 2.2.2.2 11 22\r\n",      # only the source address is too long
    b"PROXY TCP4 1.1.1.1 " + LONG + b" 11 22\r\n",      # only the destination address is too long
    b"PROXY TCP4 1.1.1.1 2.2.2.2\r\n",          # the line ends before the port of the source
    b"PROXY TCP4 1.1.1.1 2.2.2.2 123456 22\r\n",    # only the port of the source is too long
    b"PROXY TCP4 1.1.1.1 2.2.2.2 11\r\n",       # the line ends before the port of the destination
    b"PROXY TCP4 1.1.1.1 2.2.2.2 11 123456\r\n",    # only the port of the destination is too long
    b"PROXY TCP4 1.1.1.1 2.2.2.2 11 22 ",       # a space where the line has to end
    b"PROXY TCP4 255.255.255.255 255.255.255.255 65535 65535\r\n",   # the whole header, well formed
]

PORT = listening_port()
for one in HEADERS:
    print(repr(one), through(PORT, one), sep="\t")
EOF
