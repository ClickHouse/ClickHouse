#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `BSONEachRow` schema reader represents a heterogeneous document or array as a `Tuple`, while the
# parser reads the members of a document into a `Map` (and a named `Tuple` by the member names) and
# the elements of an array into an `Array`. Such a valid container must not be blamed for a structure
# mismatch when only a sibling column fails (a `UUID` stored with a wrong size).

PHRASE="does not match the structure expected by the query"

# Writes one document `{a: <container>, u: <binary of the given size>}`.
generate() {
    python3 -c '
import struct, sys
mode, n = sys.argv[1], int(sys.argv[2])
def doc(v): return struct.pack("<i", len(v) + 5) + v + b"\0"
if mode == "document":
    body = b"\x03a\0" + doc(b"\x10x\0" + struct.pack("<i", 1) + b"\x12y\0" + struct.pack("<q", 2))
elif mode == "array":
    body = b"\x04a\0" + doc(b"\x100\0" + struct.pack("<i", 1) + b"\x121\0" + struct.pack("<q", 2))
else:
    body = b"\x03a\0" + doc(b"\x02b\0" + struct.pack("<i", 5) + b"text\0" + b"\x10a\0" + struct.pack("<i", 1))
sys.stdout.buffer.write(doc(body + b"\x05u\0" + struct.pack("<i", n) + b"\x04" + b"A" * n))
' "$1" "$2"
}

run() {
    echo "-- $1 into $2"
    generate "$1" 4 | $CLICKHOUSE_LOCAL --query "CREATE TABLE t (a $2, u UUID) ENGINE = Memory; INSERT INTO t FORMAT BSONEachRow" 2>&1 \
        | if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
    generate "$1" 16 | $CLICKHOUSE_LOCAL --input-format BSONEachRow --structure "a $2, u UUID" --query "SELECT a FROM table"
}

run document 'Map(String, UInt8)'
run array 'Array(UInt8)'
run named_document 'Tuple(a UInt8, b String)'
