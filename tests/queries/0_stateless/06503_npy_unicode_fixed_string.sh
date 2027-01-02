#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

npy_hex()
{
    python3 - "$1" <<'PY'
import struct
import sys

dtype = sys.argv[1]
data = 'a\0é\0'.encode('utf-32-le') if dtype == '<U2' else b'a\0b\xff'
header = ("{'descr': '%s', 'fortran_order': False, 'shape': (2,), }" % dtype).encode().ljust(117) + b'\n'
print((b'\x93NUMPY\x01\x00' + struct.pack('<H', len(header)) + header + data).hex())
PY
}

unicode=$(npy_hex '<U2')
bytes=$(npy_hex '|S2')
for width in 8 2; do
    ${CLICKHOUSE_CLIENT} --query "SELECT hex(x) FROM format(Npy, 'x FixedString($width)', x'$unicode') ORDER BY hex(x)"
done
${CLICKHOUSE_CLIENT} --query "SELECT hex(x) FROM format(Npy, 'x FixedString(3)', x'$bytes') ORDER BY hex(x)"
${CLICKHOUSE_CLIENT} --query "SELECT x FROM format(Npy, 'x FixedString(1)', x'$unicode')" 2>&1 | grep -o -m1 TOO_LARGE_STRING_SIZE
