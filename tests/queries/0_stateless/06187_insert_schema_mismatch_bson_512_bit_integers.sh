#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `INSERT` must not blame a valid 512-bit integer given as
# BSON binary data of exactly its size when only a sibling value fails to parse.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

# A document with `x` as a binary value of `$1` bytes and `u` as a binary value of `$2` bytes.
bson() {
    python3 -c "
import struct, sys
x = b'\x05x\0' + struct.pack('<i', $1) + b'\0' + (1).to_bytes($1, 'little')
u = b'\x05u\0' + struct.pack('<i', $2) + b'\x04' + b'a' * $2
body = x + u
sys.stdout.buffer.write(struct.pack('<i', len(body) + 5) + body + b'\0')
"
}

for type in UInt512 Int512; do
    echo "-- $type: a valid value with a malformed UUID sibling"
    bson 64 4 | $CLICKHOUSE_LOCAL --query "CREATE TABLE t (x $type, u UUID) ENGINE = Memory; INSERT INTO t FORMAT BSONEachRow" 2>&1 | check
    echo "-- $type: a valid row is parsed"
    bson 64 16 | $CLICKHOUSE_LOCAL --input-format BSONEachRow --structure "x $type, u UUID" --query "SELECT x FROM table"
done
