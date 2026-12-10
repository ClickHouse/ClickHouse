#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs protobufs and ANTLR4.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prometheus remote write 1.0 sends the samples and the exemplars of a time series in separate entries of a request.
# The exemplars of an entry without samples are stored, and an entry whose exemplars are all refused adds no time series.

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_time_series_table=1 --session_timezone=UTC"

$CLIENT -n -q "
DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_plain;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_plain ENGINE = TimeSeries;
"

python3 - "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/prometheus/api/v1" "${CLICKHOUSE_DATABASE}" <<'PYTHON'
import struct, sys, urllib.error, urllib.parse, urllib.request

base, database = sys.argv[1], sys.argv[2]

def varint(n):
    n &= (1 << 64) - 1
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | 0x80 if n else b)
        if not n:
            return bytes(out)

def field(num, data):
    return varint((num << 3) | 2) + varint(len(data)) + data

def labels(pairs):
    return b''.join(field(1, field(1, n.encode()) + field(2, v.encode())) for n, v in pairs)

def series(lbls, samples, exemplars):
    out = labels(lbls)
    for ts, v in samples:
        out += field(2, varint(9) + struct.pack('<d', v) + varint(16) + varint(ts))
    for lb, v, ts in exemplars:
        out += field(3, labels(lb) + varint(17) + struct.pack('<d', v) + varint(24) + varint(ts))
    return field(1, out)

def snappy(data):
    # Snappy framing with literals only.
    out = bytearray(varint(len(data)))
    for pos in range(0, len(data), 65536):
        chunk = data[pos:pos + 65536]
        n = len(chunk) - 1
        out += bytes([n << 2]) if n < 60 else (bytes([60 << 2, n]) if n < 256 else bytes([61 << 2]) + struct.pack('<H', n))
        out += chunk
    return bytes(out)

def write(table, body):
    request = urllib.request.Request(
        base + '/write?' + urllib.parse.urlencode({'database': database, 'table': table}), data=snappy(body),
        headers={'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'})
    try:
        print('write', table, urllib.request.urlopen(request).status)
    except urllib.error.HTTPError as e:
        print('write', table, e.code)

def query(table, params):
    url = base + '/query_exemplars?' + urllib.parse.urlencode(dict(params, database=database, table=table))
    try:
        response = urllib.request.urlopen(url)
        code, body = response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        code, body = e.code, e.read().decode()
    print(code, body.strip())

T = 1724112000000
A = [('__name__', 'requests'), ('job', 'a')]
F = [('__name__', 'refused'), ('job', 'f')]
body = (
    series(A, [(T, 1.0), (T + 60000, 2.0)], [])
    + series(A, [], [([('trace_id', 'a2')], 2.0, T + 2)])
    + series(A, [], [([('trace_id', 'a1')], 1.0, T + 1)])          # out of order: older than the exemplar of the previous entry
    + series(F, [], [([('trace_id', 'f1')], 1.0, 4102444800000)])  # too far in the future
)
write('ts', body)
write('ts_plain', body)
query('ts', {'query': 'requests'})
query('ts', {'query': 'refused'})
PYTHON

echo "-- the time series stored in the table with exemplars"
$CLIENT -q "SELECT DISTINCT metric_name FROM timeSeriesTags(currentDatabase(), 'ts') ORDER BY metric_name"
$CLIENT -q "SELECT metric_name, length(samples), exemplars FROM ts FINAL ORDER BY metric_name FORMAT TSV"
echo "-- the time series stored in the table without exemplars"
$CLIENT -q "SELECT DISTINCT metric_name FROM timeSeriesTags(currentDatabase(), 'ts_plain') ORDER BY metric_name"

$CLIENT -n -q "
DROP TABLE ts;
DROP TABLE ts_plain;
"
