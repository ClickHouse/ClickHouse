#!/usr/bin/env bash

# DEFLATE and the `gzip` and `deflate` (zlib) formats are implemented in ClickHouse itself (see `src/IO/Deflate`).
# This test checks the compatibility with the reference implementation, zlib,
# which is available through the standard library of Python, in both directions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

# The data: text, numbers that change slowly, pseudo-random bytes, long runs.
# It is several times larger than the window of DEFLATE, and it takes many blocks.
python3 - "$DATA_DIR" <<'EOF'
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

GZIP = 16 + 15
ZLIB = 15


def write(name, compressed):
    with open(os.path.join(data_dir, name), "wb") as f:
        f.write(compressed)


def deflate(data, level=6, wbits=GZIP, mem_level=8, strategy=zlib.Z_DEFAULT_STRATEGY, flush_every=0, flush_mode=zlib.Z_SYNC_FLUSH):
    c = zlib.compressobj(level, zlib.DEFLATED, wbits, mem_level, strategy)
    res = []
    if flush_every:
        for pos in range(0, len(data), flush_every):
            res.append(c.compress(data[pos:pos + flush_every]))
            res.append(c.flush(flush_mode))
    else:
        res.append(c.compress(data))
    res.append(c.flush())
    return b"".join(res)


def gzip_member(data, level=6, name=None, comment=None, extra=None, header_crc=False):
    """A member of gzip with the optional fields of the header, which the standard library cannot write."""
    flags = (2 if header_crc else 0) | (4 if extra is not None else 0) | (8 if name is not None else 0) | (16 if comment is not None else 0)
    header = b"\x1f\x8b\x08" + bytes([flags]) + struct.pack("<I", 1700000000) + b"\x00\x03"
    if extra is not None:
        header += struct.pack("<H", len(extra)) + extra
    if name is not None:
        header += name + b"\0"
    if comment is not None:
        header += comment + b"\0"
    if header_crc:
        header += struct.pack("<H", zlib.crc32(header) & 0xFFFF)
    return header + deflate(data, level, -15) + struct.pack("<II", zlib.crc32(data), len(data) & 0xFFFFFFFF)


# What the reference implementation writes with various options.
for level in [0, 1, 2, 6, 9]:
    write("level_%d.gz" % level, deflate(data, level))
    write("level_%d.deflate" % level, deflate(data, level, ZLIB))
write("filtered.gz", deflate(data, 6, GZIP, 8, zlib.Z_FILTERED))
write("huffman_only.gz", deflate(data, 6, GZIP, 8, zlib.Z_HUFFMAN_ONLY))
write("rle.gz", deflate(data, 6, GZIP, 8, zlib.Z_RLE))
write("fixed.gz", deflate(data, 6, GZIP, 8, zlib.Z_FIXED))
write("fixed.deflate", deflate(data, 9, ZLIB, 8, zlib.Z_FIXED))
write("window_512.gz", deflate(data, 6, 16 + 9))
write("window_512.deflate", deflate(data, 6, 9))
write("window_4096.deflate", deflate(data, 9, 12))
write("mem_level_1.gz", deflate(data, 6, GZIP, 1))
write("mem_level_9.gz", deflate(data, 9, GZIP, 9))
write("sync_flushes.gz", deflate(data, 6, GZIP, flush_every=1000))
write("full_flushes.gz", deflate(data, 3, GZIP, flush_every=50000, flush_mode=zlib.Z_FULL_FLUSH))
write("sync_flushes.deflate", deflate(data, 1, ZLIB, flush_every=7))
write("header_fields.gz", gzip_member(data, 6, name=b"input.bin", comment=b"A comment.", extra=b"AB\x04\x00\x01\x02\x03\x04", header_crc=True))
write("header_name.gz", gzip_member(data, 1, name=b"x" * 5000))
write("header_crc.gz", gzip_member(data, 9, header_crc=True))

# Several streams one after another: they are read as one.
third = len(data) // 3
write("concatenated.gz",
    deflate(data[:third], 1) + gzip_member(data[third:2 * third], 9, name=b"second") + deflate(b"") + deflate(data[2 * third:], 0))
write("concatenated.deflate",
    deflate(data[:third], 1, ZLIB) + deflate(data[third:2 * third], 9, 10) + deflate(b"", 6, ZLIB) + deflate(data[2 * third:], 0, ZLIB))
write("empty.gz", deflate(b""))
write("empty.deflate", deflate(b"", 6, ZLIB))

# Damaged files.
good = deflate(data, 6)
good_zlib = deflate(data, 6, ZLIB)
write("truncated.gz", good[:len(good) // 2])
write("truncated_trailer.gz", good[:-3])
damaged = bytearray(good)
damaged[len(damaged) // 2] ^= 0x10
write("damaged.gz", bytes(damaged))
write("wrong_crc.gz", good[:-8] + bytes([good[-8] ^ 1]) + good[-7:])
write("wrong_size.gz", good[:-4] + bytes([good[-4] ^ 1]) + good[-3:])
write("not_gzip.gz", b"This is not a gzip file. " * 10)
write("garbage_after.gz", good + b"There is garbage after the stream.")
write("reserved_flag.gz", good[:3] + b"\x20" + good[4:])
write("wrong_header_crc.gz", gzip_member(data, 1, header_crc=True)[:10] + b"\x00\x00" + gzip_member(data, 1, header_crc=True)[12:])
write("truncated.deflate", good_zlib[:len(good_zlib) // 2])
write("wrong_adler.deflate", good_zlib[:-1] + bytes([good_zlib[-1] ^ 1]))
write("not_zlib.deflate", b"This is not a zlib stream. " * 10)
dictionary = zlib.compressobj(6, zlib.DEFLATED, ZLIB, 8, zlib.Z_DEFAULT_STRATEGY, b"ClickHouse MergeTree")
write("preset_dictionary.deflate", dictionary.compress(data) + dictionary.flush())
EOF

EXPECTED=$(cat "$DATA_DIR/expected.txt")

echo "Reading what the reference implementation has written"
NAMES="level_0.gz level_1.gz level_2.gz level_6.gz level_9.gz level_0.deflate level_1.deflate level_2.deflate level_6.deflate level_9.deflate
    filtered.gz huffman_only.gz rle.gz fixed.gz fixed.deflate window_512.gz window_512.deflate window_4096.deflate mem_level_1.gz mem_level_9.gz
    sync_flushes.gz full_flushes.gz sync_flushes.deflate header_fields.gz header_name.gz header_crc.gz concatenated.gz concatenated.deflate"
EMPTY_NAMES="empty.gz empty.deflate"
DAMAGED_NAMES="truncated.gz truncated_trailer.gz damaged.gz wrong_crc.gz wrong_size.gz not_gzip.gz garbage_after.gz reserved_flag.gz wrong_header_crc.gz
    truncated.deflate wrong_adler.deflate not_zlib.deflate preset_dictionary.deflate"

# All the files are read by one run of clickhouse-local, a query per file. The queries for the damaged files fail,
# and the exceptions, which contain the names of the files, go to the other file.
QUERIES=""
for name in $NAMES $EMPTY_NAMES $DAMAGED_NAMES
do
    QUERIES+="SELECT '$name', length(data), CRC32(data) FROM file('$DATA_DIR/$name', RawBLOB, 'data String');"
done
$CLICKHOUSE_LOCAL --ignore-error --query "$QUERIES" > "$DATA_DIR/results.txt" 2> "$DATA_DIR/errors.txt"

for name in $NAMES
do
    RESULT=$(awk -F '\t' -v name="$name" '$1 == name { print $2 "\t" $3 }' "$DATA_DIR/results.txt")
    [ "$RESULT" == "$EXPECTED" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done
# An empty stream is read without an error, and it gives no rows.
for name in $EMPTY_NAMES
do
    RESULT=$(awk -F '\t' -v name="$name" '$1 == name { print $2 "\t" $3 }' "$DATA_DIR/results.txt")
    ERRORS=$(grep -c -F "/$name" "$DATA_DIR/errors.txt")
    [ "$RESULT" == "" ] && [ "$ERRORS" == "0" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done

echo "Reading damaged files"
for name in $DAMAGED_NAMES
do
    grep -F "DB::Exception" "$DATA_DIR/errors.txt" | grep -F "/$name" | grep -o -F 'CANNOT_DECOMPRESS' | sort -u | tr '\n' ' ' | sed "s/^/$name: /"
    echo
    [ "$(awk -F '\t' -v name="$name" '$1 == name' "$DATA_DIR/results.txt")" != "" ] && echo "$name: FAIL: the damaged file was read"
done

echo "Writing with all the levels, and the reference implementation reads it"
# One thread: the serial writer, with the levels from 0 to 12. Four threads: the parallel writer of gzip for the levels up to 9.
QUERIES=""
for level in 0 1 2 3 4 5 6 7 8 9 10 11 12
do
    for format in gz deflate
    do
        QUERIES+="INSERT INTO FUNCTION file('$DATA_DIR/written_${level}.${format}', RawBLOB, 'data String')
            SELECT data FROM file('$DATA_DIR/input.bin', RawBLOB, 'data String')
            SETTINGS output_format_compression_level = $level, max_generic_compression_threads = 1;"
    done
done
for level in 1 3 6 9
do
    QUERIES+="INSERT INTO FUNCTION file('$DATA_DIR/written_parallel_${level}.gz', RawBLOB, 'data String')
        SELECT data FROM file('$DATA_DIR/input.bin', RawBLOB, 'data String')
        SETTINGS output_format_compression_level = $level, max_generic_compression_threads = 4;"
done
$CLICKHOUSE_LOCAL --query "$QUERIES"

python3 - "$DATA_DIR" <<'EOF'
import os
import sys
import zlib

data_dir = sys.argv[1]
with open(os.path.join(data_dir, "input.bin"), "rb") as f:
    data = f.read()


def check(name, wbits):
    """The whole file must be one stream, and nothing may follow it."""
    with open(os.path.join(data_dir, name), "rb") as f:
        compressed = f.read()
    d = zlib.decompressobj(wbits)
    ok = d.decompress(compressed) == data and d.eof and not d.unused_data
    return len(compressed), ok


sizes = {}
for level in range(13):
    sizes[level], ok_gzip = check("written_%d.gz" % level, 16 + 15)
    _, ok_zlib = check("written_%d.deflate" % level, 15)
    print("level %d: %s %s" % (level, "OK" if ok_gzip else "FAIL", "OK" if ok_zlib else "FAIL"))
for level in [1, 3, 6, 9]:
    _, ok = check("written_parallel_%d.gz" % level, 16 + 15)
    print("parallel, level %d: %s" % (level, "OK" if ok else "FAIL"))

print("the level 0 does not compress:", len(data) < sizes[0] < len(data) + len(data) // 1000 + 100)
print("higher levels compress better:", sizes[12] < sizes[9] < sizes[6] < sizes[3] < sizes[1] < len(data))
EOF

rm -rf "$DATA_DIR"
