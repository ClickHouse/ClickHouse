#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the library for Avro.

# The third-party libraries that are written against zlib get its API from ClickHouse (see `src/IO/Deflate/compat`).
# This test checks DEFLATE against the reference implementation of zlib from the standard library of Python:
# in zip archives, which ClickHouse reads without third-party libraries, and in Avro files,
# whose `deflate` codec uses the API of zlib through Boost.Iostreams.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

python3 - "$DATA_DIR" <<'EOF'
import json
import os
import sys
import zipfile
import zlib

data_dir = sys.argv[1]
rows = [(i * 3, "value %d" % (i % 1000)) for i in range(200000)]
tsv = "".join("%d\t%s\n" % row for row in rows).encode()

# A zip archive with the files compressed at different levels, and with a file that is not compressed.
with zipfile.ZipFile(os.path.join(data_dir, "archive.zip"), "w") as archive:
    archive.writestr("stored.tsv", tsv, zipfile.ZIP_STORED)
    for level in [1, 6, 9]:
        archive.writestr("deflated_%d.tsv" % level, tsv, zipfile.ZIP_DEFLATED, level)


# An Avro file with the `deflate` codec: blocks of raw DEFLATE.
def encode_long(value):
    value = (value << 1) ^ (value >> 63)
    res = bytearray()
    while value >= 0x80:
        res.append((value & 0x7F) | 0x80)
        value >>= 7
    res.append(value)
    return bytes(res)


def encode_bytes(value):
    return encode_long(len(value)) + value


schema = {"type": "record", "name": "row", "fields": [{"name": "x", "type": "long"}, {"name": "s", "type": "string"}]}
sync = bytes(range(16))
avro = bytearray(b"Obj\x01")
avro += encode_long(2)
avro += encode_bytes(b"avro.schema") + encode_bytes(json.dumps(schema).encode())
avro += encode_bytes(b"avro.codec") + encode_bytes(b"deflate")
avro += encode_long(0)
avro += sync
for begin, level in zip(range(0, len(rows), 50000), [1, 6, 9, 0]):
    block = b"".join(encode_long(x) + encode_bytes(s.encode()) for x, s in rows[begin:begin + 50000])
    compressor = zlib.compressobj(level, zlib.DEFLATED, -15)
    compressed = compressor.compress(block) + compressor.flush()
    avro += encode_long(50000) + encode_long(len(compressed)) + compressed + sync
with open(os.path.join(data_dir, "from_python.avro"), "wb") as f:
    f.write(avro)
EOF

REFERENCE=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM (SELECT number * 3 AS x, 'value ' || toString(number % 1000) AS s FROM numbers(200000))")

echo "Reading a zip archive"
for name in stored deflated_1 deflated_6 deflated_9
do
    RESULT=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM file('$DATA_DIR/archive.zip :: $name.tsv', TSV, 'x UInt64, s String')")
    [ "$RESULT" == "$REFERENCE" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done

echo "Reading an Avro file with the deflate codec"
RESULT=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM file('$DATA_DIR/from_python.avro', Avro, 'x UInt64, s String')")
[ "$RESULT" == "$REFERENCE" ] && echo "OK" || echo "FAIL: $RESULT"

echo "Writing an Avro file with the deflate codec"
$CLICKHOUSE_LOCAL --query "
    INSERT INTO FUNCTION file('$DATA_DIR/from_clickhouse.avro', Avro, 'x UInt64, s String')
    SELECT number * 3 AS x, 'value ' || toString(number % 1000) AS s FROM numbers(200000)
    SETTINGS output_format_avro_codec = 'deflate', output_format_avro_sync_interval = 65536"
RESULT=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM file('$DATA_DIR/from_clickhouse.avro', Avro, 'x UInt64, s String')")
[ "$RESULT" == "$REFERENCE" ] && echo "ClickHouse reads it: OK" || echo "ClickHouse reads it: FAIL: $RESULT"

# The reference implementation of zlib must be able to decompress every block of the file.
python3 - "$DATA_DIR" <<'EOF'
import os
import sys
import zlib

with open(os.path.join(sys.argv[1], "from_clickhouse.avro"), "rb") as f:
    avro = f.read()

pos = 4


def decode_long():
    global pos
    value = 0
    shift = 0
    while True:
        byte = avro[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            break
    return (value >> 1) ^ -(value & 1)


def decode_bytes():
    global pos
    size = decode_long()
    pos += size
    return avro[pos - size:pos]


metadata = {}
while True:
    count = decode_long()
    if count == 0:
        break
    if count < 0:
        count = -count
        decode_long()
    for _ in range(count):
        key = decode_bytes()
        metadata[key] = decode_bytes()
pos += 16

blocks = 0
rows = 0
uncompressed_size = 0
ok = metadata.get(b"avro.codec") == b"deflate"
while pos < len(avro):
    rows += decode_long()
    block = decode_bytes()
    pos += 16
    decompressor = zlib.decompressobj(-15)
    uncompressed_size += len(decompressor.decompress(block))
    ok = ok and decompressor.eof and not decompressor.unused_data
    blocks += 1

print("The reference implementation reads it:", "OK" if ok and rows == 200000 and blocks > 1 and uncompressed_size > 2000000 else "FAIL")
EOF

rm -rf "$DATA_DIR"
