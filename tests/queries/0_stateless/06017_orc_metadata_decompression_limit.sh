#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest, the test uses S3.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./orc_malformed.lib
. "$CUR_DIR"/orc_malformed.lib

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

# The footer, the metadata and the stripe footer of these files are valid messages of 256 MiB, which are 260 KB
# compressed: one unknown field that spans the whole message. A message is decompressed into memory as a whole,
# so that memory must count against the memory limit.
python3 - "$WORK_DIR" <<'EOF'
import sys
import zlib

out_dir = sys.argv[1]
BLOCK = 1 << 20


def varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append(v & 0x7F | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def number(field, value):
    return varint(field << 3) + varint(value)


def message(field, data):
    return varint(field << 3 | 2) + varint(len(data)) + data


def chunk(raw):
    compressor = zlib.compressobj(9, zlib.DEFLATED, -15)
    compressed = compressor.compress(raw) + compressor.flush()
    return (len(compressed) << 1).to_bytes(3, 'little') + compressed


def large_message(size):
    key = varint(100 << 3 | 2)
    length_size = next(n for n in range(1, 11) if len(varint(size - len(key) - n)) == n)
    head = key + varint(size - len(key) - length_size)
    return chunk(head + bytes(BLOCK - len(head))) + chunk(bytes(BLOCK)) * (size // BLOCK - 1)


def write(name, stripes, metadata, footer):
    # footerLength, compression = ZLIB, compressionBlockSize, version 0.12, metadataLength, writerVersion, magic.
    postscript = (number(1, len(footer)) + number(2, 1) + number(3, BLOCK) + message(4, varint(0) + varint(12))
                  + number(5, len(metadata)) + number(6, 9) + message(8000, b'ORC'))
    with open(f'{out_dir}/{name}', 'wb') as f:
        f.write(b'ORC' + stripes + metadata + footer + postscript + bytes([len(postscript)]))


# struct<x:bigint>
types = message(4, number(1, 12) + message(2, varint(1)) + message(3, b'x')) + message(4, number(1, 4))
stripe_footer = large_message(256 << 20)
# A stripe of one row at offset 3, which has only the footer.
stripe = number(1, 3) + number(4, len(stripe_footer)) + number(5, 1)

write('footer.orc', b'', b'', large_message(256 << 20))
write('metadata.orc', b'', large_message(256 << 20), chunk(types))
write('small_metadata.orc', b'', large_message(1 << 20), chunk(types))
write('stripe_footer.orc', stripe_footer, b'', chunk(number(1, 3) + message(3, stripe) + types + number(6, 1)))
EOF

LIMIT='max_memory_usage = 100000000'

orc_check footer "$WORK_DIR/footer.orc" 'x Int64' "SELECT count(), sum(x) FROM SOURCE" '' "$LIMIT"
orc_check metadata "$WORK_DIR/metadata.orc" 'x Int64' "SELECT count(), sum(x) FROM SOURCE" '' "$LIMIT"
orc_check stripe_footer "$WORK_DIR/stripe_footer.orc" 'x Int64' "SELECT count(), sum(x) FROM SOURCE" '' "$LIMIT"
# The same as `metadata`, but the message is 1 MiB.
orc_check small_metadata "$WORK_DIR/small_metadata.orc" 'x Int64' "SELECT count(), sum(x) FROM SOURCE" '' "$LIMIT"
