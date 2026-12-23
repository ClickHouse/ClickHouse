#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build is without bzip2

# The methods of zip archives that `06037_zip_archives_python_interop` does not have:
# `bzip2`, against the `zipfile` module of Python in both directions,
# and `xz`, which Python does not have, written and read by ClickHouse.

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
import zipfile

data_dir = sys.argv[1]
tsv = "".join("%d\tvalue %d\n" % (i * 3, i % 1000) for i in range(100000)).encode()


def path(name):
    return os.path.join(data_dir, name)


# The size and the checksum are in the headers before the data.
with zipfile.ZipFile(path("seekable.zip"), "w", zipfile.ZIP_BZIP2) as archive:
    archive.writestr("data.tsv", tsv)


class Unseekable(io.RawIOBase):
    def __init__(self, file):
        self.file = file

    def writable(self):
        return True

    def write(self, data):
        return self.file.write(data)


# The archive is written to a stream without seeks: the sizes and the checksum are in the data descriptor
# after the data, and the sizes are of 8 bytes (Zip64).
with open(path("streamed.zip"), "wb") as f:
    with zipfile.ZipFile(Unseekable(f), "w") as archive:
        info = zipfile.ZipInfo("data.tsv")
        info.compress_type = zipfile.ZIP_BZIP2
        with archive.open(info, "w", force_zip64=True) as entry:
            entry.write(tsv)

# The checksum in the central directory is changed: the data is decompressed without errors, and it is not what the archive says.
with open(path("seekable.zip"), "rb") as f:
    data = bytearray(f.read())
struct.pack_into("<I", data, data.index(b"PK\x01\x02") + 16, 0x12345678)
with open(path("wrong_checksum.zip"), "wb") as f:
    f.write(data)
EOF

REFERENCE=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM (SELECT number * 3 AS x, 'value ' || toString(number % 1000) AS s FROM numbers(100000))")

echo "Reading the archives written by Python"
for archive in seekable streamed
do
    RESULT=$($CLICKHOUSE_LOCAL --query "SELECT count(), sum(x), sum(cityHash64(s)) FROM file('$DATA_DIR/$archive.zip :: data.tsv', TSV, 'x UInt64, s String')" 2>&1)
    [ "$RESULT" == "$REFERENCE" ] && echo "$archive: OK" || echo "$archive: FAIL: $RESULT"
done
echo "wrong_checksum: $($CLICKHOUSE_LOCAL --query "SELECT count() FROM file('$DATA_DIR/wrong_checksum.zip :: data.tsv', TSV, 'x UInt64, s String')" 2>&1 | grep -o -m1 "Checksum mismatch" | head -n1)"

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
    BACKUP TABLE t TO File('$DATA_DIR/backups/bzip2.zip') SETTINGS compression_method = 'bzip2' FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/bzip2_fast.zip') SETTINGS compression_method = 'bzip2', compression_level = 1 FORMAT Null;
    BACKUP TABLE t TO File('$DATA_DIR/backups/xz.zip') SETTINGS compression_method = 'xz' FORMAT Null;
"

python3 - "$DATA_DIR/backups" <<'EOF'
import os
import sys
import zipfile

for name in ["bzip2", "bzip2_fast"]:
    with zipfile.ZipFile(os.path.join(sys.argv[1], name + ".zip")) as archive:
        infos = archive.infolist()
        problems = []
        # Reads every file and checks its size and checksum.
        if archive.testzip() is not None:
            problems.append("corrupted file")
        if ".backup" not in archive.namelist() or len(infos) < 5:
            problems.append("files")
        if any(info.compress_type != zipfile.ZIP_BZIP2 for info in infos):
            problems.append("method")
        if sum(info.file_size for info in infos) < 300000:
            problems.append("size")
        print(name + ":", "OK" if not problems else "FAIL: " + ", ".join(problems))

# Python cannot decompress the method `xz`, but it reads the headers: the number of the method is 95.
with zipfile.ZipFile(os.path.join(sys.argv[1], "xz.zip")) as archive:
    infos = archive.infolist()
    correct = len(infos) >= 5 and all(info.compress_type == 95 for info in infos)
    print("xz, the number of the method:", "OK" if correct else "FAIL: %s" % sorted(set(info.compress_type for info in infos)))
EOF

echo "ClickHouse restores the backups"
for name in bzip2 bzip2_fast xz
do
    RESULT=$($CLICKHOUSE_LOCAL --config-file "$DATA_DIR/config.xml" --path "$DATA_DIR/data_$name" --query "
        RESTORE TABLE t FROM File('$DATA_DIR/backups/$name.zip') FORMAT Null;
        SELECT count(), sum(x), sum(cityHash64(s)) FROM t;
    " 2>&1)
    [ "$RESULT" == "$REFERENCE" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done

rm -rf "$DATA_DIR"
