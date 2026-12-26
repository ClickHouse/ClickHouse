#!/usr/bin/env bash

# A file in a zip archive with the method `lzma` (14) holds the version of the LZMA SDK, the properties of the filter
# and a raw LZMA stream (PKWARE APPNOTE.TXT, 4.4.4 and 5.8.8). The size of the file comes from the headers of the
# archive, so the data of the stream has to end exactly there, with or without an end-of-stream marker after it.
# A stream that ends anywhere else, and a stream whose range coder does not start with a zero byte, make a corrupted
# archive: reading such a file gives CANNOT_UNPACK_ARCHIVE, and nothing of the file is returned.
#
# The streams are made by the `lzma` module of Python and then cut, or changed in one byte, or kept whole while the
# size in the headers is lowered. The payloads are short on purpose: with them the range decoder is below its top
# value exactly at the places where the decoder compares its input with the end of the input, after the
# end-of-stream marker (`The qui`) and after the last byte of the file (`T`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

python3 - "$DATA_DIR" <<'EOF'
import lzma
import os
import struct
import sys
import zlib

name = b"file.txt"


def stream_of(plain):
    """The properties and the raw LZMA stream of `plain`: the header and the body of the `.lzma` format."""
    alone = lzma.compress(plain, format=lzma.FORMAT_ALONE, filters=[{"id": lzma.FILTER_LZMA1, "preset": 1}])
    return alone[:5], alone[13:]


def write(archive_name, plain, properties, stream, size):
    # The header of the method: the version of the LZMA SDK, the size of the properties, and the properties.
    data = struct.pack("<BBH", 9, 4, len(properties)) + properties + stream
    checksum = zlib.crc32(plain[:size])
    local = struct.pack("<IHHHHHIIIHH", 0x04034B50, 63, 0, 14, 0, 0, checksum, len(data), size, len(name), 0) + name
    central = (
        struct.pack("<IHHHHHHIIIHHHHHII", 0x02014B50, 63, 63, 0, 14, 0, 0, checksum, len(data), size, len(name), 0, 0, 0, 0, 0, 0)
        + name
    )
    end = struct.pack("<IHHHHIIH", 0x06054B50, 0, 0, 1, 1, len(central), len(local) + len(data), 0)
    with open(os.path.join(sys.argv[1], archive_name + ".zip"), "wb") as f:
        f.write(local + data + central + end)


text = b"The qui"
properties, stream = stream_of(text)
write("text", text, properties, stream, len(text))
# The range coder starts with a byte that the encoder always writes as zero.
write("first_byte", text, properties, bytes([1]) + stream[1:], len(text))
# The stream ends with the end-of-stream marker, and the last byte of the range coder is missing.
write("cut_after_marker", text, properties, stream[:-1], len(text))

one = b"T"
properties, stream = stream_of(one)
write("one_byte", one, properties, stream, len(one))
# The stream ends with the only byte of the file, and the end-of-stream marker after it is missing.
write("cut_after_data", one, properties, stream[:-6], len(one))

repeated = b"abc" * 10
properties, stream = stream_of(repeated)
write("repeated", repeated, properties, stream, len(repeated))
# The whole stream, but the headers promise a shorter file: a match of the stream runs past the end of the file.
write("match_past_size", repeated, properties, stream, 10)
EOF

function read_file()
{
    echo "$1: $($CLICKHOUSE_LOCAL --query "SELECT d FROM file('$DATA_DIR/$1.zip :: file.txt', RawBLOB, 'd String') SETTINGS max_read_buffer_size = 1048576" 2>&1 | head -n1)"
}

function read_corrupted()
{
    echo "$1: $($CLICKHOUSE_LOCAL --query "SELECT d FROM file('$DATA_DIR/$1.zip :: file.txt', RawBLOB, 'd String') SETTINGS max_read_buffer_size = 1048576" 2>&1 | grep -o -m1 CANNOT_UNPACK_ARCHIVE)"
}

read_file text
read_corrupted first_byte
read_corrupted cut_after_marker
read_file one_byte
read_corrupted cut_after_data
read_file repeated
read_corrupted match_past_size

rm -rf "$DATA_DIR"
