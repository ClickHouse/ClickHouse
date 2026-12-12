#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_unit_axes.nc

# The row space has the axis `x` of length 65536 followed by 65536 axes of the dimension `d` of
# length one, used by `v`. Moving from row to row carried over all the unit axes, so reading the
# first chunk of `w` took billions of steps even though it uses only `x`.
python3 - "$FILE" <<'PYTHON'
import struct
import sys

u32 = lambda n: struct.pack('>I', n)


def name(s):
    b = s.encode()
    return u32(len(b)) + b + bytes(-len(b) % 4)


def header(begin):
    absent = bytes(8)
    h = b'CDF\x01' + u32(0) + u32(10) + u32(2)
    h += name('x') + u32(65536) + name('d') + u32(1) + absent
    h += u32(11) + u32(2)
    h += name('v') + u32(65536) + u32(1) * 65536
    h += absent + u32(4) + u32(4) + u32(begin)
    h += name('w') + u32(1) + u32(0)
    h += absent + u32(4) + u32(65536 * 4) + u32(begin + 4)
    return h


with open(sys.argv[1], 'wb') as out:
    out.write(header(len(header(0))) + u32(42) + b''.join(u32(i) for i in range(65536)))
PYTHON

$CLICKHOUSE_LOCAL -q "SELECT w FROM file('$FILE', NetCDF, 'w Int32') LIMIT 3 SETTINGS max_threads = 1"
$CLICKHOUSE_LOCAL -q "SELECT count(), sum(w), min(v), max(v) FROM file('$FILE', NetCDF, 'w Int32, v Int32') SETTINGS max_threads = 1"

rm -f "$FILE"
