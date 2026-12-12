#!/usr/bin/env bash

# ClickHouse reads and writes zip archives by itself, without third-party libraries.
# This test checks the reader against the archives written by the `zipfile` module of Python, including malformed ones,
# and the writer (in backups) against the reader of Python.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR/backups"

python3 - "$DATA_DIR" <<'EOF'
import io
import os
import struct
import sys
import warnings
import zipfile

# Archives with several files of the same name are made on purpose.
warnings.simplefilter("ignore")

data_dir = sys.argv[1]
tsv = "".join("%d\tvalue %d\n" % (i * 3, i % 1000) for i in range(100000)).encode()
methods = {"stored": zipfile.ZIP_STORED, "deflated": zipfile.ZIP_DEFLATED, "lzma": zipfile.ZIP_LZMA}


def path(name):
    return os.path.join(data_dir, name)


# The sizes and the checksums are in the headers before the data.
with zipfile.ZipFile(path("seekable.zip"), "w") as archive:
    for name, method in methods.items():
        archive.writestr(name + ".tsv", tsv, method)
    archive.writestr("empty.tsv", b"")
    archive.comment = b"The comment of the archive"


class Unseekable(io.RawIOBase):
    def __init__(self, file):
        self.file = file

    def writable(self):
        return True

    def write(self, data):
        return self.file.write(data)


# The archive is written to a stream without seeks: the sizes and the checksums are in the data descriptors
# after the data, and the sizes are of 8 bytes (Zip64).
with open(path("streamed.zip"), "wb") as f:
    with zipfile.ZipFile(Unseekable(f), "w") as archive:
        for name, method in methods.items():
            info = zipfile.ZipInfo(name + ".tsv")
            info.compress_type = method
            with archive.open(info, "w", force_zip64=True) as entry:
                entry.write(tsv)

with open(path("seekable.zip"), "rb") as f:
    seekable = f.read()

# Data before the archive, as in self-extracting archives: the offsets in the archive do not count it.
with open(path("prepended.zip"), "wb") as f:
    f.write(b"#!/bin/sh\n" * 1000 + seekable)

# The names are compared as they are: `*` is not a wildcard. Of several files of the same name, the first one is read.
with zipfile.ZipFile(path("names.zip"), "w", zipfile.ZIP_DEFLATED) as archive:
    for i, name in enumerate(["*", "a.txt", "dir\\b.txt", "dup.txt", "dup.txt"]):
        archive.writestr(zipfile.ZipInfo(name), "file %d with the name %s\n" % (i, name))


def find_central_record(data, name):
    pos = 0
    while True:
        pos = data.index(b"PK\x01\x02", pos)
        name_size = struct.unpack_from("<H", data, pos + 28)[0]
        if data[pos + 46 : pos + 46 + name_size] == name:
            return pos
        pos += 4


def write_malformed(name, modify):
    data = bytearray(seekable)
    data = modify(data)
    with open(path(name), "wb") as f:
        f.write(data)


def set_checksum(data):
    struct.pack_into("<I", data, find_central_record(data, b"deflated.tsv") + 16, 0x12345678)
    return data


def set_smaller_size(data):
    struct.pack_into("<I", data, find_central_record(data, b"deflated.tsv") + 24, len(tsv) - 1)
    return data


def set_larger_size(data):
    struct.pack_into("<I", data, find_central_record(data, b"deflated.tsv") + 24, len(tsv) + 1)
    return data


def change_data(data):
    # `stored.tsv` is the first file: its data is right after its local header.
    # A letter is changed, so the file is still valid TSV.
    data[30 + len("stored.tsv") + tsv.index(b"value", len(tsv) // 2)] ^= 0x01
    return data


def set_offset(data):
    struct.pack_into("<I", data, find_central_record(data, b"deflated.tsv") + 42, 0x7FFFFFF0)
    return data


def set_offset_of_empty_file(data):
    struct.pack_into("<I", data, find_central_record(data, b"empty.tsv") + 42, 0x7FFFFFF0)
    return data


def set_checksum_of_empty_file(data):
    struct.pack_into("<I", data, find_central_record(data, b"empty.tsv") + 16, 0x12345678)
    return data


def set_size_of_stored_file(data):
    struct.pack_into("<I", data, find_central_record(data, b"stored.tsv") + 24, len(tsv) - 1)
    return data


write_malformed("wrong_checksum.zip", set_checksum)
write_malformed("smaller_size.zip", set_smaller_size)
write_malformed("larger_size.zip", set_larger_size)
write_malformed("changed_data.zip", change_data)
write_malformed("wrong_offset.zip", set_offset)
write_malformed("wrong_offset_of_empty_file.zip", set_offset_of_empty_file)
write_malformed("wrong_checksum_of_empty_file.zip", set_checksum_of_empty_file)
write_malformed("wrong_size_of_stored_file.zip", set_size_of_stored_file)
write_malformed("truncated.zip", lambda data: data[:-30])
write_malformed("not_an_archive.zip", lambda data: data[:1000])
EOF

REFERENCE=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM (SELECT number * 3 AS x, 'value ' || toString(number % 1000) AS s FROM numbers(100000))")

function read_file()
{
    $CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM file('$DATA_DIR/$1 :: $2', TSV, 'x UInt64, s String')" 2>&1
}

echo "Reading the archives written by Python"
for archive in seekable streamed prepended
do
    for name in stored deflated lzma
    do
        RESULT=$(read_file "$archive.zip" "$name.tsv")
        [ "$RESULT" == "$REFERENCE" ] && echo "$archive, $name: OK" || echo "$archive, $name: FAIL: $RESULT"
    done
done
$CLICKHOUSE_LOCAL --query "SELECT count() FROM file('$DATA_DIR/seekable.zip :: empty.tsv', TSV, 'x UInt64, s String')"
$CLICKHOUSE_LOCAL --query "SELECT DISTINCT _file FROM file('$DATA_DIR/streamed.zip :: *.tsv', TSV, 'x UInt64, s String') ORDER BY _file"

echo "Names"
function read_name()
{
    RESULT=$($CLICKHOUSE_LOCAL --query "SELECT * FROM file('$DATA_DIR/names.zip :: $1', LineAsString)" 2>&1)
    echo "$1: ${RESULT:-no rows}"
}
read_name 'a.txt'
read_name 'dup.txt'
# A backslash in a name is the same as a slash.
read_name 'dir/b.txt'
read_name 'dir\\b.txt'
# No such files: the names are case-sensitive, and the file `*` does not match every name.
read_name 'A.TXT'
read_name 'b.txt'
$CLICKHOUSE_LOCAL --query "SELECT * FROM file('$DATA_DIR/names.zip :: *', LineAsString) ORDER BY ALL"

echo "Malformed archives"
function read_malformed()
{
    echo "$1: $(read_file "$1.zip" "$2.tsv" | grep -o -m1 -E "$3" | head -n1)"
}
read_malformed wrong_checksum deflated "Checksum mismatch"
read_malformed wrong_checksum stored "^100000"
read_malformed smaller_size deflated "Size mismatch"
read_malformed larger_size deflated "Size mismatch"
read_malformed changed_data stored "Checksum mismatch"
read_malformed changed_data lzma "^100000"
read_malformed wrong_offset deflated "CANNOT_UNPACK_ARCHIVE"
read_malformed wrong_offset lzma "^100000"
# The headers and the checksum of a file without data are checked as well.
read_malformed wrong_offset_of_empty_file empty "CANNOT_UNPACK_ARCHIVE"
read_malformed wrong_offset_of_empty_file stored "^100000"
read_malformed wrong_checksum_of_empty_file empty "Checksum mismatch"
read_malformed wrong_checksum_of_empty_file stored "^100000"
# The data of a file that is stored as it is has the size of the file.
read_malformed wrong_size_of_stored_file stored "Size mismatch"
read_malformed wrong_size_of_stored_file deflated "^100000"
read_malformed truncated deflated "CANNOT_UNPACK_ARCHIVE"
read_malformed not_an_archive deflated "CANNOT_UNPACK_ARCHIVE"

echo "Python reads the archives written by ClickHouse"
cat > "$DATA_DIR/config.xml" <<CONFIG
<clickhouse>
    <backups>
        <allowed_path>$DATA_DIR/backups</allowed_path>
    </backups>
</clickhouse>
CONFIG

$CLICKHOUSE_LOCAL --config-file "$DATA_DIR/config.xml" --path "$DATA_DIR/data" --query "
    CREATE TABLE t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t SELECT number * 3, 'value ' || toString(number % 1000) FROM numbers(100000);
    BACKUP TABLE t TO File('$DATA_DIR/backups/store.zip') SETTINGS compression_method = 'store' FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/deflate.zip') SETTINGS compression_method = 'deflate' FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/deflate_fast.zip') SETTINGS compression_method = 'deflate', compression_level = 1 FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/lzma.zip') SETTINGS compression_method = 'lzma', compression_level = 3 FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/no_compression.zip') SETTINGS compression_method = 'lzma', compression_level = 0 FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/zstd.zip') SETTINGS compression_method = 'zstd' FORMAT Null;
"

python3 - "$DATA_DIR/backups" <<'EOF'
import os
import sys
import zipfile

expected_methods = {
    "store": zipfile.ZIP_STORED,
    "deflate": zipfile.ZIP_DEFLATED,
    "deflate_fast": zipfile.ZIP_DEFLATED,
    "lzma": zipfile.ZIP_LZMA,
    "no_compression": zipfile.ZIP_STORED,
}
for name, method in expected_methods.items():
    with zipfile.ZipFile(os.path.join(sys.argv[1], name + ".zip")) as archive:
        infos = archive.infolist()
        problems = []
        # Reads every file and checks its size and checksum.
        if archive.testzip() is not None:
            problems.append("corrupted file")
        if ".backup" not in archive.namelist() or len(infos) < 5:
            problems.append("files")
        if any(info.compress_type != method for info in infos):
            problems.append("method")
        if sum(info.file_size for info in infos) < 300000:
            problems.append("size")
        # A regular file that its owner can read and write.
        if any(info.external_attr >> 16 != 0o100644 for info in infos):
            problems.append("attributes")
        print(name + ":", "OK" if not problems else "FAIL: " + ", ".join(problems))
EOF

echo "The deprecated number of the method zstd"
# The method `zstd` has the number 93. The specification had the number 20 for it before that, and there are
# archives with it. Python changes the number in every local header and every record of the central directory.
python3 - "$DATA_DIR/backups/zstd.zip" "$DATA_DIR/backups/zstd_deprecated.zip" <<'EOF'
import struct
import sys
import zipfile

with zipfile.ZipFile(sys.argv[1]) as archive:
    offsets = [info.header_offset for info in archive.infolist()]
    pos = archive.start_dir

with open(sys.argv[1], "rb") as f:
    data = bytearray(f.read())

changed = 0
for offset in offsets:
    assert data[offset : offset + 4] == b"PK\x03\x04"
    if struct.unpack_from("<H", data, offset + 8)[0] == 93:
        struct.pack_into("<H", data, offset + 8, 20)
        changed += 1
for _ in offsets:
    assert data[pos : pos + 4] == b"PK\x01\x02"
    if struct.unpack_from("<H", data, pos + 10)[0] == 93:
        struct.pack_into("<H", data, pos + 10, 20)
        changed += 1
    name_size, extra_size, comment_size = struct.unpack_from("<HHH", data, pos + 28)
    pos += 46 + name_size + extra_size + comment_size

with open(sys.argv[2], "wb") as f:
    f.write(data)
print("changed headers:", "OK" if changed >= 10 and changed % 2 == 0 else "FAIL: %d" % changed)
EOF

RESULT=$($CLICKHOUSE_LOCAL --config-file "$DATA_DIR/config.xml" --path "$DATA_DIR/data_restored" --query "
    RESTORE TABLE t FROM File('$DATA_DIR/backups/zstd_deprecated.zip') FORMAT Null;
    SELECT count(), sum(x), sum(cityHash64(s)) FROM t;
" 2>&1)
[ "$RESULT" == "$REFERENCE" ] && echo "restored: OK" || echo "restored: FAIL: $RESULT"

echo "A truncated stream of the method zstd"
# The largest file of the backup is put into two archives of one file: as it is, and without the last byte
# of its compressed data, with the headers of the cut data. This byte is of the checksum of the zstd frame,
# so all the data of the file is decompressed, and it is an error anyway: the stream has not ended.
EXPECTED_SIZE=$(python3 - "$DATA_DIR/backups/zstd.zip" "$DATA_DIR" <<'EOF'
import os
import struct
import sys
import zipfile

with zipfile.ZipFile(sys.argv[1]) as archive:
    info = max(archive.infolist(), key=lambda info: info.file_size)
with open(sys.argv[1], "rb") as f:
    data = f.read()

name_size, extra_size = struct.unpack_from("<HH", data, info.header_offset + 26)
start = info.header_offset + 30 + name_size + extra_size
compressed = data[start : start + info.compress_size]

name = b"file.bin"
for archive_name, cut in [("zstd_whole.zip", 0), ("zstd_truncated.zip", 1)]:
    stream = compressed[: len(compressed) - cut]
    local = struct.pack("<IHHHHHIIIHH", 0x04034B50, 20, 0, 93, 0, 0, info.CRC, len(stream), info.file_size, len(name), 0) + name
    central = struct.pack("<IHHHHHHIIIHHHHHII", 0x02014B50, 20, 20, 0, 93, 0, 0, info.CRC, len(stream), info.file_size, len(name), 0, 0, 0, 0, 0, 0) + name
    end = struct.pack("<IHHHHIIH", 0x06054B50, 0, 0, 1, 1, len(central), len(local) + len(stream), 0)
    with open(os.path.join(sys.argv[2], archive_name), "wb") as f:
        f.write(local + stream + central + end)

print(info.file_size)
EOF
)
RESULT=$($CLICKHOUSE_LOCAL --query "SELECT length(d) FROM file('$DATA_DIR/zstd_whole.zip :: file.bin', RawBLOB, 'd String')" 2>&1)
[ "$RESULT" == "$EXPECTED_SIZE" ] && echo "zstd_whole: OK" || echo "zstd_whole: FAIL: $RESULT instead of $EXPECTED_SIZE"
echo "zstd_truncated: $($CLICKHOUSE_LOCAL --query "SELECT length(d) FROM file('$DATA_DIR/zstd_truncated.zip :: file.bin', RawBLOB, 'd String')" 2>&1 | grep -o -m1 "ZSTD stream is truncated" | head -n1)"

rm -rf "$DATA_DIR"
