#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

# Readers skip the records that they do not know, for example a private record in the summary section.
python3 - "$TMP_DIR/private_record.mcap" <<'EOF'
import struct
import sys


def pack_record(opcode, content):
    return struct.pack("<BQ", opcode, len(content)) + content


def pack_string(value):
    return struct.pack("<I", len(value)) + value


MAGIC = b"\x89MCAP0\r\n"
data = MAGIC + pack_record(0x01, pack_string(b"ros2") + pack_string(b"clickhouse-test"))
summary = (
    pack_record(0x03, struct.pack("<H", 1) + pack_string(b"Log") + pack_string(b"jsonschema") + pack_string(b"{}"))
    + pack_record(0x80, b"private")
    + pack_record(0x04, struct.pack("<HH", 1, 1) + pack_string(b"/log") + pack_string(b"json") + pack_string(b""))
)
footer = pack_record(0x02, struct.pack("<QQI", len(data), 0, 0))
open(sys.argv[1], "wb").write(data + summary + footer + MAGIC)
EOF

$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$TMP_DIR/private_record.mcap', MCAPMetadata)"
