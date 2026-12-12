#!/usr/bin/env bash

# The data of a file in a zip archive with the method `lzma` ends in one of two ways, told by the bit 1 of the flags:
# - the bit is set: with an end-of-stream marker (the `zipfile` module of Python writes it so);
# - the bit is not set: at the size of the file from the headers, without a marker.
# With the size, the marker may be present anyway.
#
# Python cannot write a stream without the marker, so the test has two streams of `Hello\nWorld!\n`,
# with the marker and without it: these are the test files of xz, `good-known_size-with_eopm.lzma`
# and `good-known_size-without_eopm.lzma`, without their headers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

python3 - "$DATA_DIR" <<'EOF'
import os
import struct
import sys
import zlib

plain = b"Hello\nWorld!\n"
properties = bytes.fromhex("5d00100000")
with_marker = bytes.fromhex("00241949986f051527270d7678d02a681715ffff75f80000")
without_marker = bytes.fromhex("00241949986f051527270d7678d0291d2000")
name = b"file.txt"
MARKER_FLAG = 0x02

# The name of the archive, the stream, the flags, the size of the file in the headers.
archives = [
    ("size", without_marker, 0, len(plain)),
    ("size_and_marker", with_marker, 0, len(plain)),
    ("marker", with_marker, MARKER_FLAG, len(plain)),
    # The flag promises a marker, and the stream ends without it.
    ("no_marker", without_marker, MARKER_FLAG, len(plain)),
    # The stream goes on after the size from the headers.
    ("smaller_size", without_marker, 0, len(plain) - 1),
    # The stream ends, with the marker and without it, before the size from the headers.
    ("larger_size_and_marker", with_marker, 0, len(plain) + 1),
    ("larger_size", without_marker, 0, len(plain) + 1),
]

for archive_name, stream, flags, size in archives:
    # The header of the method: the version of LZMA SDK, the size of the properties, and the properties.
    data = struct.pack("<BBH", 9, 4, len(properties)) + properties + stream
    checksum = zlib.crc32(plain[:size])
    local = struct.pack("<IHHHHHIIIHH", 0x04034B50, 63, flags, 14, 0, 0, checksum, len(data), size, len(name), 0) + name
    central = struct.pack("<IHHHHHHIIIHHHHHII", 0x02014B50, 63, 63, flags, 14, 0, 0, checksum, len(data), size, len(name), 0, 0, 0, 0, 0, 0) + name
    end = struct.pack("<IHHHHIIH", 0x06054B50, 0, 0, 1, 1, len(central), len(local) + len(data), 0)
    with open(os.path.join(sys.argv[1], archive_name + ".zip"), "wb") as f:
        f.write(local + data + central + end)
EOF

function read_archive()
{
    echo "$1: $($CLICKHOUSE_LOCAL --query "SELECT replaceAll(d, '\n', '/') FROM file('$DATA_DIR/$1.zip :: file.txt', RawBLOB, 'd String')" 2>&1 | grep -o -m1 -E "$2" | head -n1)"
}

read_archive size "^Hello/World!/$"
read_archive size_and_marker "^Hello/World!/$"
read_archive marker "^Hello/World!/$"
read_archive no_marker "Cannot decompress the LZMA stream"
read_archive smaller_size "Cannot decompress the LZMA stream"
read_archive larger_size_and_marker "Cannot decompress the LZMA stream"
read_archive larger_size "Cannot decompress the LZMA stream"

rm -rf "$DATA_DIR"
