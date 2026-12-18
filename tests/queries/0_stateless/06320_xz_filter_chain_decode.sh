#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fixtures need the lzma module of python3.

# Reading an .xz block whose filter chain is not empty (delta before LZMA2).
# The xz writer of ClickHouse never emits a filter chain, so the files are built here.
# Expected results follow the xz file format specification (block header flags, the
# uncompressed size field of the block header) and src/IO/LZMA/Decoders.cpp: a block
# that ends before its data does is reported as LZMA_STREAM_DECODER_FAILED.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR=$CLICKHOUSE_USER_FILES_UNIQUE
rm -rf "${DIR:?}"
mkdir -p "$DIR"
trap 'rm -rf "${DIR:?}"' EXIT

python3 - "$DIR" <<'PY'
import lzma
import sys
import zlib

out = sys.argv[1]
payload = b''.join(b'%d\tabcdefghijklmnopqr\n' % i for i in range(60000))
blob = lzma.compress(
    payload,
    format=lzma.FORMAT_XZ,
    filters=[{'id': lzma.FILTER_DELTA, 'dist': 1}, {'id': lzma.FILTER_LZMA2, 'preset': 1}])
with open(out + '/full.xz', 'wb') as f:
    f.write(blob)

corrupt = bytearray(blob)
corrupt[len(blob) // 2] ^= 0x7f
with open(out + '/corrupt.xz', 'wb') as f:
    f.write(bytes(corrupt))

# The offset at which more than 1 MiB, the size of the output buffer of the reader,
# is decoded. A file that ends there leaves the decoder inside a match with no input.
decompressor = lzma.LZMADecompressor(lzma.FORMAT_XZ)
size = 0
for cut in range(1, len(blob) + 1):
    size += len(decompressor.decompress(blob[cut - 1:cut]))
    if size > 1024 * 1024:
        break
with open(out + '/cut.xz', 'wb') as f:
    f.write(blob[:cut])


def put_number(value):
    """The variable length integer of the xz format."""
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def get_number(data, pos):
    value = 0
    shift = 0
    while True:
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, pos
        shift += 7


# The same cut, with the uncompressed size of the block declared as the part that is left:
# flag 0x80 of the block header, the size, the padding to four bytes and the CRC32 again.
head = blob[12:12 + (blob[12] + 1) * 4]
pos = 2
for _ in range((head[1] & 3) + 1):
    _, pos = get_number(head, pos)
    properties, pos = get_number(head, pos)
    pos += properties
body = bytes([head[1] | 0x80]) + put_number(1024 * 1024) + head[2:pos]
padding = -(1 + len(body)) % 4
new_head = bytes([(1 + len(body) + padding) // 4]) + body + b'\0' * padding
new_head += zlib.crc32(new_head).to_bytes(4, 'little')
with open(out + '/cut_sized.xz', 'wb') as f:
    f.write(blob[:12] + new_head + blob[12 + len(head):cut])
PY

NAME=$CLICKHOUSE_TEST_UNIQUE_NAME
STRUCTURE="c1 UInt32, c2 String"

# A filter chain that is decoded completely, over more than one output buffer.
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(c1) FROM file('$NAME/full.xz', 'TSV', '$STRUCTURE')"

# A damaged byte, a file that ends inside the block, and the same file with the
# uncompressed size of the block declared.
for name in corrupt cut cut_sized
do
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM file('$NAME/$name.xz', 'TSV', '$STRUCTURE')" 2>&1 \
        | grep -o -m1 -F 'LZMA_STREAM_DECODER_FAILED'
done
