#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the fail point is global for the server, and a query of another test to a kdb+ table would hit it.
# Tag no-fasttest: the Fast test build has no fail points.

# The sources of a query look at the parts of a kdb+ table, and a source that has no rows to read waits for the part
# that another source looks at. If that source fails when it is done with the part, as it does when the limit of memory
# does not let it keep the part, the sources that wait are told: the query ends with the exception and does not wait forever.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The fail point does not stay for the other tests, whatever happens here.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT kdb_fail_to_keep_opened_part"' EXIT

# The first column of the table is one serialized object of 16 MiB. It tells the number of the rows, and it is loaded
# as a whole for that: looking at the table takes a while, so the other sources of the query wait for the one that does it.
python3 - "$DIR" <<'EOF'
import os
import struct
import sys

root = sys.argv[1]
MANY = 1 << 21

def write(path, data, size=None):
    path = os.path.join(root, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as f:
        f.write(data)
        if size is not None:
            f.truncate(size)

def names_of_columns(names):
    return b'\xff\x01\x0b\x00' + struct.pack('<i', len(names)) + b''.join(n.encode() + b'\0' for n in names)

# A vector of longs as a serialized object: the type, the attribute, the number of the values, the values.
def serialized_longs(count, values=()):
    return b'\xff\x01\x07\x00' + struct.pack('<i', count) + struct.pack('<%dq' % len(values), *values)

# A vector of longs as kdb+ writes a column of them.
def vector_of_longs(count, values=()):
    return b'\xfe\x20\x07\x00\x00\x00\x00\x00' + struct.pack('<q', count) + struct.pack('<%dq' % len(values), *values)

write('t/.d', names_of_columns(['big', 'id']))
write('t/big', serialized_longs(MANY), 8 + 8 * MANY)
write('t/id', vector_of_longs(MANY, [1, 2, 3]), 16 + 8 * MANY)
EOF

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT count(), sum(id) FROM kdb('$DIR/t') SETTINGS max_threads = 8;
    SYSTEM ENABLE FAILPOINT kdb_fail_to_keep_opened_part;
    SELECT count(), sum(id) FROM kdb('$DIR/t') SETTINGS max_threads = 8; -- { serverError FAULT_INJECTED }
    SYSTEM DISABLE FAILPOINT kdb_fail_to_keep_opened_part;
    SELECT count(), sum(id) FROM kdb('$DIR/t') SETTINGS max_threads = 8;
"

rm -rf "$DIR"
