#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

# One uncompressed stripe of two rows and 100 Int64 columns, which are 0 in the first row and 1 in the second.
$CLICKHOUSE_LOCAL -q "SELECT $(seq -s ', ' -f 'number AS c%g' 0 99) FROM numbers(2)
    SETTINGS output_format_orc_compression_method = 'none' FORMAT ORC" > "$WORK_DIR/stripe.orc"

# The same file with the stripe repeated 1000 times. Its metadata section has the statistics of every column of every
# stripe: about 2 MB, but about 70 MB after parsing, more than the memory limit below.
python3 - "$WORK_DIR/stripe.orc" "$WORK_DIR/wide.orc" 1000 <<'PYEOF'
import sys

STRIPES = int(sys.argv[3])


def varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append(v & 0x7F | 0x80)
        v >>= 7
    return bytes(out + bytes([v]))


def read_varint(b, i):
    v = shift = 0
    while True:
        v |= (b[i] & 0x7F) << shift
        shift += 7
        i += 1
        if not b[i - 1] & 0x80:
            return v, i


def fields(msg):
    """Yields (field number, value, raw bytes) of a message with varint and length-delimited fields."""
    i = 0
    while i < len(msg):
        start = i
        key, i = read_varint(msg, i)
        v, i = read_varint(msg, i)
        if key & 7 == 2:
            v, i = msg[i:i + v], i + v
        yield key >> 3, v, msg[start:i]


data = open(sys.argv[1], 'rb').read()
ps = data[-1 - data[-1]:-1]
ps_fields = dict((n, v) for n, v, _ in fields(ps))
footer_end = len(data) - 1 - len(ps)
footer = data[footer_end - ps_fields[1]:footer_end]
metadata = data[footer_end - ps_fields[1] - ps_fields[5]:footer_end - ps_fields[1]]
info = dict((n, v) for n, v, _ in fields(next(v for n, v, _ in fields(footer) if n == 3)))
stripe = data[info[1]:info[1] + info.get(2, 0) + info[3] + info[4]]

body = bytearray(data[:info[1]])
stripes = b''
for _ in range(STRIPES):
    entry = b''.join(varint(n << 3) + varint(v) for n, v in [(1, len(body)), (2, info.get(2, 0)), (3, info[3]), (4, info[4]), (5, info[5])])
    stripes += varint(3 << 3 | 2) + varint(len(entry)) + entry
    body += stripe

new_footer = b''
stripes_written = False
for n, _, raw in fields(footer):
    if n == 3:
        if not stripes_written:
            new_footer += stripes
            stripes_written = True
    elif n == 2:
        new_footer += varint(2 << 3) + varint(len(body))
    elif n == 6:
        new_footer += varint(6 << 3) + varint(info[5] * STRIPES)
    else:
        new_footer += raw
new_metadata = metadata * STRIPES
replaced = {1: varint(1 << 3) + varint(len(new_footer)), 5: varint(5 << 3) + varint(len(new_metadata))}
new_ps = b''.join(replaced.get(n, raw) for n, _, raw in fields(ps))
with open(sys.argv[2], 'wb') as f:
    f.write(bytes(body) + new_metadata + new_footer + new_ps + bytes([len(new_ps)]))
PYEOF

FILE="$WORK_DIR/wide.orc"
LIMIT="max_memory_usage = '30M'"

# The statistics of the stripes are not read without the filter pushdown.
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(c0), sum(c99) FROM file('$FILE', ORC) SETTINGS $LIMIT"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('$FILE', ORC) SETTINGS $LIMIT" | wc -l
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(c1) FROM file('$FILE', ORC) WHERE c1 = 1 SETTINGS $LIMIT, input_format_orc_filter_push_down = 0"
# With the filter pushdown, the statistics of a stripe are parsed when the stripe is read.
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(c1) FROM file('$FILE', ORC) WHERE c1 = 1 SETTINGS $LIMIT, input_format_orc_filter_push_down = 1"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$FILE', ORC) WHERE indexHint(c1 = 1) SETTINGS $LIMIT, input_format_orc_filter_push_down = 1"
