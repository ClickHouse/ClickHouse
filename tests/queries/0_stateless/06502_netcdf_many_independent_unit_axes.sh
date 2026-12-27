#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_independent_unit_axes.nc

# The file has 3000 dimensions of length one, and every variable `v<i>` uses its own dimension
# `d<i>`, so the row space has 3000 axes and one row. Every column kept a stride for every axis of
# the row space, which took memory proportional to the square of the number of variables.
python3 - "$FILE" <<'PYTHON'
import struct
import sys

u32 = lambda n: struct.pack('>I', n)
N = 3000


def name(s):
    b = s.encode()
    return u32(len(b)) + b + bytes(-len(b) % 4)


def header(begin):
    absent = bytes(8)
    h = b'CDF\x01' + u32(0) + u32(10) + u32(N)
    h += b''.join(name(f'd{i}') + u32(1) for i in range(N))
    h += absent + u32(11) + u32(N)
    h += b''.join(name(f'v{i}') + u32(1) + u32(i) + absent + u32(4) + u32(4) + u32(begin + 4 * i) for i in range(N))
    return h


with open(sys.argv[1], 'wb') as out:
    out.write(header(len(header(0))) + b''.join(u32(i) for i in range(N)))
PYTHON

$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$FILE', NetCDF) SETTINGS max_threads = 1, max_memory_usage = '64Mi' FORMAT Null"
$CLICKHOUSE_LOCAL -q "SELECT count(), v0, v1, v1500, v2999 FROM file('$FILE', NetCDF) GROUP BY ALL SETTINGS max_threads = 1, max_memory_usage = '64Mi'"

rm -f "$FILE"
