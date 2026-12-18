#!/usr/bin/env bash

# The `xz` format is implemented in ClickHouse itself (see `src/IO/LZMA`).
# This test checks the compatibility with the reference implementation, liblzma from XZ Utils,
# which is available through the standard library of Python, in both directions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

# The data: text, numbers that change slowly, pseudo-random bytes, long runs.
# It is larger than the dictionary of the lowest level, and it takes several chunks of LZMA2.
python3 - "$DATA_DIR" <<'EOF'
import base64
import lzma
import os
import random
import struct
import sys
import zlib

data_dir = sys.argv[1]
random.seed(12345)

words = ["ClickHouse", "MergeTree", "SELECT", "column", "granule", "replica", "shard", "codec", "index", "mark"]
parts = []
for i in range(12000):
    parts.append(("%d\t%s %s\t%.3f\n" % (i * 7, random.choice(words), random.choice(words), random.random())).encode())
parts.append(b"".join(struct.pack("<I", i * i // 3) for i in range(20000)))
parts.append(random.randbytes(100000))
parts.append(b"\0" * 100000 + b"abcdefgh" * 10000)
data = b"".join(parts)

with open(os.path.join(data_dir, "input.bin"), "wb") as f:
    f.write(data)
with open(os.path.join(data_dir, "expected.txt"), "w") as f:
    f.write("%d\t%d\n" % (len(data), zlib.crc32(data)))


def write(name, compressed):
    with open(os.path.join(data_dir, name + ".xz"), "wb") as f:
        f.write(compressed)


# What the reference implementation writes with various options.
write("preset_0", lzma.compress(data, preset=0))
write("preset_6", lzma.compress(data, preset=6))
write("preset_9_extreme", lzma.compress(data, preset=9 | lzma.PRESET_EXTREME))
write("check_none", lzma.compress(data, check=lzma.CHECK_NONE, preset=1))
write("check_crc32", lzma.compress(data, check=lzma.CHECK_CRC32, preset=1))
write("check_sha256", lzma.compress(data, check=lzma.CHECK_SHA256, preset=1))
write("delta_4", lzma.compress(data, filters=[{"id": lzma.FILTER_DELTA, "dist": 4}, {"id": lzma.FILTER_LZMA2, "preset": 2}]))
write("delta_256", lzma.compress(data, filters=[{"id": lzma.FILTER_DELTA, "dist": 256}, {"id": lzma.FILTER_LZMA2, "preset": 0}]))
for name in ["X86", "ARM", "ARMTHUMB", "POWERPC", "IA64", "SPARC"]:
    write("bcj_" + name.lower(), lzma.compress(data, filters=[{"id": getattr(lzma, "FILTER_" + name)}, {"id": lzma.FILTER_LZMA2, "preset": 1}]))
write("two_filters", lzma.compress(data, filters=[
    {"id": lzma.FILTER_DELTA, "dist": 2}, {"id": lzma.FILTER_X86, "start_offset": 4096}, {"id": lzma.FILTER_LZMA2, "preset": 1}]))
write("lc0_lp2_pb0", lzma.compress(data, filters=[{"id": lzma.FILTER_LZMA2, "preset": 3, "lc": 0, "lp": 2, "pb": 0, "dict_size": 65536}]))
write("lc4_lp0_pb4", lzma.compress(data, filters=[{"id": lzma.FILTER_LZMA2, "preset": 4, "lc": 4, "lp": 0, "pb": 4, "dict_size": 4096}]))
write("binary_tree_2", lzma.compress(data, filters=[{"id": lzma.FILTER_LZMA2, "preset": 5, "mf": lzma.MF_BT2, "nice_len": 20, "depth": 5}]))

# Several streams one after another, with padding between them: they are read as one.
third = len(data) // 3
write("concatenated",
    lzma.compress(data[:third], preset=0) + b"\0" * 8
    + lzma.compress(data[third:2 * third], preset=3, check=lzma.CHECK_CRC32)
    + lzma.compress(b"")
    + lzma.compress(data[2 * third:], preset=1, check=lzma.CHECK_SHA256) + b"\0" * 4)

# A file with several blocks that have the sizes in their headers, as the multi-threaded encoder writes it:
# `xz -T2 --block-size=4096 -1 --check=sha256`. The standard library of Python cannot write such files.
multi_block = base64.b64decode(
    "/Td6WFoAAArh+wyhA8BPgCAhARAAAAAA1HAGn+AP/wBHXQAYAkihmX1cZjWt3KzcSkawl9d9SjsulyMiPsj4NYePM2U1/1fsW4i+Xll3x/eXXV8DswL/ijk7"
    "6wteYNeiMTWFjD0AkkcXAAAA80qrBoM5vfvLQIlcgSPHLSAAqOOWPQBckBvQTosJrm0DwE+AICEBEAAAAADUcAaf4A//AEddABkCSMGRkIO+O59+UH+wlFXV"
    "qwVBIosPId5GJo32PhjWeO5KuPQoHye35VyQcCfvJIM9zyOByUwmHd4kHGWrjIkdo1rGJ+IAAAAcKbRk6cRaqlUchNl/C+tFKkY4MQvCO6E7M33he/hfNgPA"
    "RZAOIQEQAAAAAAjSGMjgBw8APV0AGgJI4YmigeAQyNNaxvRCxEC2LLVHnRqSgqSbr8JuQ16GSFujU75TEUQD2zlhhUrmV8AiK0FvPy6W5nW8AAAAAABd8Quf"
    "F8PKYuFtDLSq20mOxlQuScUMlOv65GWwUQaFvwADf4Agf4AgdZAOAKxCdoATOoPXAwAAAAAKWVo=")
write("multi_block", multi_block)
multi_block_data = b"".join(b"%d\t%s\n" % (i % 7, b"abc"[i % 3:i % 3 + 1]) for i in range(2500))
print("multi_block: the reference implementation reads it:", lzma.decompress(multi_block) == multi_block_data)
with open(os.path.join(data_dir, "expected_multi_block.txt"), "w") as f:
    f.write("%d\t%d\n" % (len(multi_block_data), zlib.crc32(multi_block_data)))

# Damaged files.
good = lzma.compress(data, preset=1)
write("truncated", good[:len(good) // 2])
damaged = bytearray(good)
damaged[len(damaged) // 2] ^= 0x10
write("damaged", bytes(damaged))
write("wrong_check", good[:-33] + bytes([good[-33] ^ 1]) + good[-32:])
write("not_xz", b"This is not an xz file. " * 10)
write("garbage_after", good + b"There is garbage after the stream.")
EOF

EXPECTED=$(cat "$DATA_DIR/expected.txt")
EXPECTED_MULTI_BLOCK=$(cat "$DATA_DIR/expected_multi_block.txt")

echo "Reading what the reference implementation has written"
NAMES="preset_0 preset_6 preset_9_extreme check_none check_crc32 check_sha256 delta_4 delta_256
    bcj_x86 bcj_arm bcj_armthumb bcj_powerpc bcj_ia64 bcj_sparc two_filters lc0_lp2_pb0 lc4_lp0_pb4 binary_tree_2 concatenated multi_block"

DAMAGED_NAMES="truncated damaged wrong_check not_xz garbage_after"

# All the files are read by one run of clickhouse-local, a query per file. The queries for the damaged files fail,
# and the exceptions, which contain the names of the files, go to the other file.
QUERIES=""
for name in $NAMES $DAMAGED_NAMES
do
    QUERIES+="SELECT '$name', length(data), CRC32(data) FROM file('$DATA_DIR/$name.xz', RawBLOB, 'data String');"
done
$CLICKHOUSE_LOCAL --ignore-error --query "$QUERIES" > "$DATA_DIR/results.txt" 2> "$DATA_DIR/errors.txt"

for name in $NAMES
do
    RESULT=$(grep -P "^$name\t" "$DATA_DIR/results.txt" | cut -f 2-)
    [ "$name" == "multi_block" ] && WANTED=$EXPECTED_MULTI_BLOCK || WANTED=$EXPECTED
    [ "$RESULT" == "$WANTED" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done

echo "Reading damaged files"
for name in $DAMAGED_NAMES
do
    grep -F "DB::Exception" "$DATA_DIR/errors.txt" | grep -F "/$name.xz" \
        | grep -o -E 'LZMA_[A-Z_]+_ERROR|Trailing data after the end of the xz stream|LZMA_STREAM_DECODER_FAILED' | sort -u | tr '\n' ' ' \
        | sed "s/^/$name: /"
    echo
    grep -q -P "^$name\t" "$DATA_DIR/results.txt" && echo "$name: FAIL: the damaged file was read"
done

echo "Writing with all the levels, and the reference implementation reads it"
QUERIES=""
for level in 0 1 2 3 4 5 6 7 8 9
do
    QUERIES+="INSERT INTO FUNCTION file('$DATA_DIR/level_$level.xz', RawBLOB, 'data String')
        SELECT data FROM file('$DATA_DIR/input.bin', RawBLOB, 'data String')
        SETTINGS output_format_compression_level = $level;"
done
$CLICKHOUSE_LOCAL --query "$QUERIES"

python3 - "$DATA_DIR" <<'EOF'
import lzma
import os
import sys

data_dir = sys.argv[1]
with open(os.path.join(data_dir, "input.bin"), "rb") as f:
    data = f.read()

sizes = []
for level in range(10):
    with open(os.path.join(data_dir, "level_%d.xz" % level), "rb") as f:
        compressed = f.read()
    sizes.append(len(compressed))
    print("level %d: %s" % (level, "OK" if lzma.decompress(compressed) == data else "FAIL"))

# The levels from 6 to 9 differ only in the size of the dictionary, which is larger than this data.
print("higher levels compress better:", sizes[6] < sizes[3] < sizes[0] < len(data))
EOF

rm -rf "$DATA_DIR"
