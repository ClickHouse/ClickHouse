#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE=$CUR_DIR/data_zlib/02013_zlib_read_after_eof_data

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS graphite;"

$CLICKHOUSE_CLIENT -q "CREATE TABLE graphite(\`Path\` String, \`Value\` Float64, \`Time\` UInt32, \`Date\` Date, \`Timestamp\` UInt32) \
    ENGINE = MergeTree PARTITION BY toYYYYMM(Date) ORDER BY (Path, Time) SETTINGS index_granularity = 8192;"

# Streams a gzip body with chunked transfer encoding, one HTTP chunk per piece the compressor emits,
# so the gzip header arrives in a chunk of its own.
python3 - "$DATA_FILE" <<'PY'
import http.client
import os
import sys
import urllib.parse
import zlib


def chunks():
    compressor = zlib.compressobj(wbits=31)
    with open(sys.argv[1], "rb") as data:
        while block := data.read(32768):
            if piece := compressor.compress(block):
                yield piece
    yield compressor.flush()


query = urllib.parse.quote(f"INSERT INTO {os.environ['CLICKHOUSE_DATABASE']}.graphite FORMAT RowBinary")
connection = http.client.HTTPConnection(os.environ["CLICKHOUSE_HOST"], int(os.environ["CLICKHOUSE_PORT_HTTP"]))
connection.request("POST", f"/?query={query}", body=chunks(), headers={"Content-Encoding": "gzip"}, encode_chunked=True)
response = connection.getresponse()
body = response.read()
if response.status != 200:
    sys.exit(f"ClickHouse response status {response.status}: {body.decode()}")
PY

$CLICKHOUSE_CLIENT -q "SELECT count() FROM graphite;"

$CLICKHOUSE_CLIENT -q "drop table graphite;"
