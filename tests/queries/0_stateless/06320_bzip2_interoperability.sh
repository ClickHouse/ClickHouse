#!/usr/bin/env bash

# The `bzip2` format is implemented in ClickHouse itself (see `src/IO/Bzip2`).
# This test checks the compatibility with the reference implementation, libbzip2,
# which is available through the standard library of Python, in both directions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

# The data: text, numbers that change slowly, pseudo-random bytes, runs of all lengths around the limits
# of the run-length encoding of the format, long runs. It takes several blocks at the lowest level.
python3 - "$DATA_DIR" <<'EOF'
import bz2
import os
import struct
import sys
import zlib

data_dir = sys.argv[1]

# The pseudo-random numbers do not depend on the version of Python.
state = 12345


def rand():
    global state
    state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
    return state >> 33


words = ["ClickHouse", "MergeTree", "SELECT", "column", "granule", "replica", "shard", "codec", "index", "mark"]
parts = []
for i in range(9000):
    parts.append(("%d\t%s %s\t%d\n" % (i * 7, words[rand() % len(words)], words[rand() % len(words)], rand() % 100000)).encode())
parts.append(b"".join(struct.pack("<I", i * i // 3) for i in range(20000)))
parts.append(bytes(rand() & 0xFF for _ in range(60000)))
for length in list(range(1, 12)) + [250, 251, 252, 253, 254, 255, 256, 257, 258, 259, 260, 509, 510, 511, 1000]:
    parts.append(bytes([65 + length % 26]) * length + b"|")
parts.append(b"\0" * 150000 + b"abcdefgh" * 5000)
data = b"".join(parts)

expected = {}


def write(name, compressed, original):
    with open(os.path.join(data_dir, name + ".bz2"), "wb") as f:
        f.write(compressed)
    if original is not None:
        expected[name] = "%d\t%d" % (len(original), zlib.crc32(original))


with open(os.path.join(data_dir, "input.bin"), "wb") as f:
    f.write(data)

# What the reference implementation writes.
for level in (1, 5, 9):
    write("level_%d" % level, bz2.compress(data, level), data)

# Several streams one after another, one of them is empty: they are read as one.
third = len(data) // 3
write("concatenated",
    bz2.compress(data[:third], 1) + bz2.compress(b"") + bz2.compress(data[third:2 * third], 9) + bz2.compress(data[2 * third:], 3),
    data)

write("empty", bz2.compress(b""), b"")
write("one_byte", bz2.compress(b"x"), b"x")

# The blocks that are repetitions of a shorter string have many equal rotations.
zeros = b"\0" * 2550000
write("zeros", bz2.compress(zeros, 1), zeros)
repeated = b"abcab" * 100000
write("repeated", bz2.compress(repeated, 2), repeated)
with open(os.path.join(data_dir, "repeated.bin"), "wb") as f:
    f.write(zeros + repeated)

# Damaged files.
good = bz2.compress(data, 9)
write("truncated", good[:len(good) // 2], None)
# The checksum of the first block is after the headers of the stream and of the block: 4 and 6 bytes.
write("wrong_block_check", good[:10] + bytes([good[10] ^ 1]) + good[11:], None)
# The checksum of the stream is the last 32 bits before the padding to a whole byte.
write("wrong_stream_check", good[:-3] + bytes([good[-3] ^ 1]) + good[-2:], None)
write("damaged_data", good[:1000] + bytes([good[1000] ^ 0x10]) + good[1001:], None)
write("not_bzip2", b"This is not a bzip2 file. " * 10, None)
write("garbage_after", good + b"There is garbage after the stream.", None)

with open(os.path.join(data_dir, "expected.txt"), "w") as f:
    for name, value in expected.items():
        f.write("%s\t%s\n" % (name, value))
EOF

echo "Reading what the reference implementation has written"
NAMES="level_1 level_5 level_9 concatenated empty one_byte zeros repeated"
DAMAGED_NAMES="truncated wrong_block_check wrong_stream_check damaged_data not_bzip2 garbage_after"

# All the files are read by one run of clickhouse-local, a query per file. The queries for the damaged files fail,
# and the exceptions, which contain the names of the files, go to the other file.
# The sums are of one value; an empty stream gives no rows, and the sums are zeros, as its size and checksum.
QUERIES=""
for name in $NAMES $DAMAGED_NAMES
do
    QUERIES+="SELECT '$name', sum(length(data)), sum(CRC32(data)) FROM file('$DATA_DIR/$name.bz2', RawBLOB, 'data String');"
done
# The same in small pieces of the input: the decoder is stopped and continued at arbitrary places.
QUERIES+="SELECT 'small_pieces', sum(length(data)), sum(CRC32(data)) FROM file('$DATA_DIR/level_1.bz2', RawBLOB, 'data String') SETTINGS max_read_buffer_size = 1000;"
$CLICKHOUSE_LOCAL --ignore-error --query "$QUERIES" > "$DATA_DIR/results.txt" 2> "$DATA_DIR/errors.txt"

for name in $NAMES
do
    RESULT=$(grep -P "^$name\t" "$DATA_DIR/results.txt")
    WANTED=$(grep -P "^$name\t" "$DATA_DIR/expected.txt")
    [ "$RESULT" == "$WANTED" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done
RESULT=$(grep -P "^small_pieces\t" "$DATA_DIR/results.txt" | cut -f 2-)
WANTED=$(grep -P "^level_1\t" "$DATA_DIR/expected.txt" | cut -f 2-)
[ "$RESULT" == "$WANTED" ] && echo "small_pieces: OK" || echo "small_pieces: FAIL: $RESULT"

# The order of the names of the errors must not depend on the locale.
echo "Reading damaged files"
for name in $DAMAGED_NAMES
do
    grep -F "DB::Exception" "$DATA_DIR/errors.txt" | grep -F "/$name.bz2" \
        | grep -o -E 'BZ_[A-Z_]+|Unexpected end of bzip2 archive|BZIP2_STREAM_DECODER_FAILED|UNEXPECTED_END_OF_FILE' | LC_ALL=C sort -u | tr '\n' ' ' \
        | sed "s/^/$name: /"
    echo
    grep -q -P "^$name\t" "$DATA_DIR/results.txt" && echo "$name: FAIL: the damaged file was read"
done

echo "Writing with several levels, and the reference implementation reads it"
QUERIES=""
for level in 1 5 9
do
    QUERIES+="INSERT INTO FUNCTION file('$DATA_DIR/written_$level.bz2', RawBLOB, 'data String')
        SELECT data FROM file('$DATA_DIR/input.bin', RawBLOB, 'data String')
        SETTINGS output_format_compression_level = $level;"
done
QUERIES+="INSERT INTO FUNCTION file('$DATA_DIR/written_repeated.bz2', RawBLOB, 'data String')
    SELECT data FROM file('$DATA_DIR/repeated.bin', RawBLOB, 'data String')
    SETTINGS output_format_compression_level = 1;"
$CLICKHOUSE_LOCAL --query "$QUERIES"

python3 - "$DATA_DIR" <<'EOF'
import bz2
import os
import sys

data_dir = sys.argv[1]
with open(os.path.join(data_dir, "input.bin"), "rb") as f:
    data = f.read()

# The encoder makes the same decisions as the reference implementation, so the result is the same byte for byte.
sizes = []
for level in (1, 5, 9):
    with open(os.path.join(data_dir, "written_%d.bz2" % level), "rb") as f:
        compressed = f.read()
    sizes.append(len(compressed))
    print("level %d: %s, the same as the reference implementation writes: %s" % (
        level, "OK" if bz2.decompress(compressed) == data else "FAIL", compressed == bz2.compress(data, level)))

print("every level makes the data smaller:", all(size < len(data) // 2 for size in sizes))

# For a block that is a repetition of a shorter string, a field of the header of the block can differ.
with open(os.path.join(data_dir, "repeated.bin"), "rb") as f:
    repeated = f.read()
with open(os.path.join(data_dir, "written_repeated.bz2"), "rb") as f:
    compressed = f.read()
print("repetitions: %s, the same size as the reference implementation writes: %s" % (
    "OK" if bz2.decompress(compressed) == repeated else "FAIL", len(compressed) == len(bz2.compress(repeated, 1))))
EOF

rm -rf "$DATA_DIR"
