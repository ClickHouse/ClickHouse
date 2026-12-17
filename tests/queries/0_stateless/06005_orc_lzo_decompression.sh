#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the ORC format is not built in fasttest.

# The ORC specification, section "Compression" (https://orc.apache.org/specification/ORCv1/), splits
# every compressed stream into chunks with a 3-byte little-endian header whose low bit marks a chunk
# stored as is; `LZO` names the LZO1X format of the Hadoop codecs. ClickHouse writes no LZO, so the
# files are built here, all of zero rows: three valid, seven whose chunk must be rejected with
# INCORRECT_DATA. Every command follows the LZO1X byte sequences of
# https://www.kernel.org/doc/html/latest/staging/lzo.html, so a reference decoder accepts the three
# valid streams and rejects all seven. The queries go over HTTP, so no process starts. The match of
# good.orc and good_far.orc copies the column name out of an earlier item and the run after it holds
# the rest of the footer, so DESCRIBE prints the name only if the copy took 36 bytes at the right
# distance. Each malformed file is the stream of control.orc plus one command, so the output is
# already a complete footer when that command is read: a decoder that returned what it had decoded
# instead of rejecting the command would read the file as control.orc does, so the error of each one
# comes from the decoder, not from the footer parse. Two command families stay without a valid
# fixture, because src/ reads them differently from LZO1X and a test cannot fix that:
# Compression.cpp:93-106 swaps the two nonzero-literal states and Compression.cpp:75-77 ends the
# block on any 0x11 before reading its trailer. Both are tracked by
# https://github.com/ClickHouse/ClickHouse/issues/136051 and neither reading is asserted here, so
# the far match uses the 0x10 family, which is read exactly as specified.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

q() { $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" --data-binary "$1"; }

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"; mkdir -p "$DIR"

q "SELECT number AS lzo_matched_column_copied_by_a_match FROM numbers(0) FORMAT ORC SETTINGS output_format_orc_compression_method = 'none'" > "$DIR/plain.orc"

python3 - "$DIR" <<'PY'
import sys
directory = sys.argv[1]
def varint(value):                              # the base-128 encoding of protobuf
    out = bytearray()
    while value >> 7:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    return bytes(out) + bytes([value])
def field(number, value):
    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    return varint((number << 3) | 2) + varint(len(value)) + value
def orc_file(lzo, name):
    header = len(lzo) << 1      # the low bit would mark the chunk as stored as is
    chunk = bytes([header & 0xFF, (header >> 8) & 0xFF, (header >> 16) & 0xFF]) + lzo
    # footerLength, compression = LZO, blockSize, version, metadataLength, writerVersion, magic
    postscript = (field(1, len(chunk)) + field(2, 3) + field(3, 262144) + field(4, b'\x00\x0c')
                  + field(5, 0) + field(6, 6) + field(8000, b'ORC'))
    with open(directory + '/' + name, 'wb') as out:
        out.write(b'ORC' + chunk + postscript + bytes([len(postscript)]))
# The footer of the uncompressed file, at the footerLength its postscript announces, cut in two at
# the column name, which the stream of good.orc and good_far.orc then produces with a match.
NAME = b'lzo_matched_column_copied_by_a_match'
data = open(directory + '/plain.orc', 'rb').read()
postscript = data[-1 - data[-1]:-1]
length, shift, pos = 0, 0, 1                    # field 1 of a postscript is its footerLength
while postscript[pos] >= 0x80:
    length |= (postscript[pos] & 0x7F) << shift
    shift, pos = shift + 7, pos + 1
footer_length = length | (postscript[pos] << shift)
footer = data[-1 - len(postscript) - footer_length:-1 - len(postscript)]
cut = footer.index(NAME)
tail = footer[cut + len(NAME):]
named = field(5, field(1, b'k') + field(2, NAME))
item = field(5, field(1, b'k') + field(2, bytes(7 + 8 * (i % 16) for i in range(60))))
def variable_length(base, value):               # a run of zero bytes worth 255 each, then the rest
    zeros = (value - base - 1) // 255
    return bytes(zeros) + bytes([value - base - 255 * zeros])
def literals(block):                            # command 0 of a run of len(block) literals
    n = len(block) - 3
    return (bytes([n]) if n <= 0xF else b'\x00' + variable_length(0xF, n)) + block

# The match of good.orc is of family 0x20, that of good_far.orc of family 0x10 with a distance over
# 16 kB, so its padding is the fewest whole items reaching 16385 bytes. Both match lengths and both
# literal run lengths are over the limit of their command, so each one needs a continuation byte.
copies = -(-16385 // len(item))
for name, pad, command in [
        ('good.orc', item * 4, b'\x20' + variable_length(0x1F, len(NAME) - 2)),
        ('good_far.orc', item * copies, b'\x10' + variable_length(0x7, len(NAME) - 2))]:
    run = named + pad + footer[:cut]
    distance = len(run) - named.index(NAME)     # from the end of the output back to the name
    trailer = (distance - (1 if name == 'good.orc' else 0x4000)) << 2
    orc_file(literals(run) + command + bytes([trailer & 0xFF, trailer >> 8])
             + literals(tail) + b'\x11\x00\x00', name)   # then the end-of-stream marker
# control.orc is the footer plus a padding item ending in eight equal bytes, written as a literal run
# of all but the last four and a four-byte match at distance 1, so its output is a valid footer. The
# seven malformed streams append one command each: a cut-off run length; a run longer than the block;
# a 0x13 match over 16 kB away; the same with its length in a trailer; a 0x9c match 2048 bytes away;
# a run reaching past the chunk's end; a cut-off end-of-stream marker. The three matches point before
# the output's start, which is the only thing left to reject in them.
prefix = footer + field(5, field(1, b'k') + field(2, b'z' * 8)); assert len(prefix) < 2048
start = literals(prefix[:-4]) + b'\x22\x00\x00'   # a distance of 2048 is before the output's start
orc_file(start + b'\x11\x00\x00', 'control.orc')
for name, lzo in [('truncated_length', b'\x00\x00'), ('huge_length', b'\x00' + bytes(1100) + b'\x01'),
        ('far_match', b'\x13\xfc\x03'), ('far_long_match', b'\x10\xf7\xfc\x03'),
        ('near_match', b'\x9c\xff'), ('truncated_literals', b'\x05'),
        ('truncated_marker', b'\x11\x01')]:
    orc_file(start + lzo, name + '.orc')
PY

U="${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
q "DESCRIBE file('$U/good.orc', ORC) SETTINGS describe_compact_output = 1"
q "SELECT 'good', count() FROM file('$U/good.orc', ORC, 'lzo_matched_column_copied_by_a_match UInt64')"
q "DESCRIBE file('$U/good_far.orc', ORC) SETTINGS describe_compact_output = 1"
q "SELECT 'good_far', count() FROM file('$U/good_far.orc', ORC, 'lzo_matched_column_copied_by_a_match UInt64')"
q "SELECT 'control', count() FROM file('$U/control.orc', ORC, 'lzo_matched_column_copied_by_a_match UInt64')"

for name in truncated_length huge_length far_match far_long_match near_match truncated_literals truncated_marker
do
    echo -n "$name "
    q "SELECT count() FROM file('$U/$name.orc', ORC, 'lzo_matched_column_copied_by_a_match UInt64')" | grep -o -m1 'INCORRECT_DATA'
done

rm -rf "$DIR"
