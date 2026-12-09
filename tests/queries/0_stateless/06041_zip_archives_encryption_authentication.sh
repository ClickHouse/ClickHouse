#!/usr/bin/env bash

# The data of an encrypted file in a zip archive (the AES encryption of WinZip) ends with an authentication code
# of 10 bytes. The reader must verify it: a backup with a changed code or a changed ciphertext is not restored.
#
# The encryption has two versions. AE-1, which ClickHouse writes, also keeps the CRC-32 of the data.
# AE-2 has zero instead of it, so the authentication code is the only check there. The versions differ only
# in the headers, so Python makes an AE-2 archive out of the one written by ClickHouse without knowing the password.
#
# The files are stored without compression: then nothing but the authentication code and the CRC-32 can notice a change.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR/backups"

cat > "$DATA_DIR/config.xml" <<CONFIG
<clickhouse>
    <backups>
        <allowed_path>$DATA_DIR/backups</allowed_path>
    </backups>
</clickhouse>
CONFIG

REFERENCE=$($CLICKHOUSE_LOCAL --config-file "$DATA_DIR/config.xml" --path "$DATA_DIR/data" --query "
    CREATE TABLE t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t SELECT number * 3, 'value ' || toString(number % 1000) FROM numbers(10000);
    BACKUP TABLE t TO File('$DATA_DIR/backups/original.zip') SETTINGS password = 'qwerty', compression_method = 'store' FORMAT Null;
    SELECT count(), sum(x), sum(cityHash64(s)) FROM t;
")

python3 - "$DATA_DIR/backups" <<'EOF'
import os
import struct
import sys
import zipfile

directory = sys.argv[1]
with zipfile.ZipFile(os.path.join(directory, "original.zip")) as archive:
    # The largest file: a file with the data of the table.
    info = max(archive.infolist(), key=lambda info: info.compress_size)
    central_directory = archive.start_dir
with open(os.path.join(directory, "original.zip"), "rb") as f:
    original = f.read()

METHOD_AES = 99
FLAG_DATA_DESCRIPTOR = 0x08
EXTRA_FIELD_AES = 0x9901
AUTHENTICATION_CODE_SIZE = 10
PASSWORD_VERIFIER_SIZE = 2


def find_extra_field(data, start, size):
    """The position of the data of the extra field with the description of the encryption."""
    pos = start
    while pos + 4 <= start + size:
        field, field_size = struct.unpack_from("<HH", data, pos)
        if field == EXTRA_FIELD_AES:
            return pos + 4
        pos += 4 + field_size
    raise Exception("No description of the encryption in the extra fields")


# The local header of the file and its data: the salt, the password verifier, the ciphertext, the authentication code.
assert struct.unpack_from("<H", original, info.header_offset + 8)[0] == METHOD_AES
name_size, extra_size = struct.unpack_from("<HH", original, info.header_offset + 26)
local_extra = info.header_offset + 30 + name_size
data_start = local_extra + extra_size
data_end = data_start + info.compress_size
local_aes = find_extra_field(original, local_extra, extra_size)

# The record of the file in the central directory.
central = central_directory
while True:
    assert original[central : central + 4] == b"PK\x01\x02"
    name_size, extra_size, comment_size = struct.unpack_from("<HHH", original, central + 28)
    if original[central + 46 : central + 46 + name_size] == info.filename.encode():
        break
    central += 46 + name_size + extra_size + comment_size
central_aes = find_extra_field(original, central + 46 + name_size, extra_size)

version, vendor, strength = struct.unpack_from("<H2sB", original, central_aes)
assert (version, vendor) == (1, b"AE")
salt_size = 4 + 4 * strength
ciphertext_start = data_start + salt_size + PASSWORD_VERIFIER_SIZE
ciphertext_end = data_end - AUTHENTICATION_CODE_SIZE
assert ciphertext_end - ciphertext_start == info.file_size


def change_authentication_code(data):
    data[data_end - 1] ^= 0x01


def change_ciphertext(data):
    data[(ciphertext_start + ciphertext_end) // 2] ^= 0x01


def set_version_2(data):
    struct.pack_into("<H", data, local_aes, 2)
    struct.pack_into("<H", data, central_aes, 2)
    # No CRC-32: in the central directory, and in the data descriptor after the data (its signature is optional).
    struct.pack_into("<I", data, central + 16, 0)
    assert info.flag_bits & FLAG_DATA_DESCRIPTOR
    descriptor = data_end + (4 if data[data_end : data_end + 4] == b"PK\x07\x08" else 0)
    assert struct.unpack_from("<I", data, descriptor)[0] == info.CRC
    struct.pack_into("<I", data, descriptor, 0)


archives = {
    "changed_authentication_code": [change_authentication_code],
    "changed_ciphertext": [change_ciphertext],
    "version_2": [set_version_2],
    "version_2_changed_authentication_code": [set_version_2, change_authentication_code],
    "version_2_changed_ciphertext": [set_version_2, change_ciphertext],
}
for name, changes in archives.items():
    data = bytearray(original)
    for change in changes:
        change(data)
    with open(os.path.join(directory, name + ".zip"), "wb") as f:
        f.write(data)
EOF

function restore()
{
    $CLICKHOUSE_LOCAL --config-file "$DATA_DIR/config.xml" --path "$DATA_DIR/data_$1" --query "
        RESTORE TABLE t FROM File('$DATA_DIR/backups/$1.zip') SETTINGS password = 'qwerty' FORMAT Null;
        SELECT count(), sum(x), sum(cityHash64(s)) FROM t;
    " > "$DATA_DIR/$1.out" 2>&1
}

# Every archive is restored by a separate process with its own data directory, all of them at once.
for name in original version_2 changed_authentication_code changed_ciphertext version_2_changed_authentication_code version_2_changed_ciphertext
do
    restore $name &
done
wait

for name in original version_2
do
    RESULT=$(cat "$DATA_DIR/$name.out")
    [ "$RESULT" == "$REFERENCE" ] && echo "$name: OK" || echo "$name: FAIL: $RESULT"
done

for name in changed_authentication_code changed_ciphertext version_2_changed_authentication_code version_2_changed_ciphertext
do
    echo "$name: $(grep -o -m1 "The authentication code of the encrypted data does not match" "$DATA_DIR/$name.out" | head -n1)"
done

rm -rf "$DATA_DIR"
