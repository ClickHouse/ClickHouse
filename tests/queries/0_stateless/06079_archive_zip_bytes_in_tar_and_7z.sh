#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: libarchive is not built in the fast test.

# An archive is read by the format of its extension: `.zip` by the zip reader of ClickHouse, `.tar` and `.7z` by libarchive.
# libarchive does not read zip archives, so a zip archive under the name of a tar or a 7z archive is not read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

python3 - "$DATA_DIR" <<'PYTHON'
import io
import os
import sys
import tarfile
import zipfile

data_dir = sys.argv[1]
data = b"1,2\n3,4\n"

with zipfile.ZipFile(os.path.join(data_dir, "zip.zip"), "w", zipfile.ZIP_DEFLATED) as archive:
    archive.writestr("data.csv", data)

with tarfile.open(os.path.join(data_dir, "tar.tar"), "w") as archive:
    info = tarfile.TarInfo("data.csv")
    info.size = len(data)
    archive.addfile(info, io.BytesIO(data))
PYTHON

cp "$DATA_DIR/zip.zip" "$DATA_DIR/zip.tar"
cp "$DATA_DIR/zip.zip" "$DATA_DIR/zip.7z"

for name in zip.zip tar.tar zip.tar zip.7z
do
    echo "$name"
    $CLICKHOUSE_LOCAL --query "SELECT * FROM file('$DATA_DIR/$name :: data.csv', CSV, 'a UInt8, b UInt8')" 2>&1 | grep -o -E '^[0-9].*|CANNOT_UNPACK_ARCHIVE'
done

rm -rf "$DATA_DIR"
