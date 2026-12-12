#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}

# Four fixed dimensions of 65536 elements each, whose product is 2^64, and an empty unlimited
# dimension. The Cartesian product of the axes is empty, so the file has no rows, wherever the empty
# dimension is declared.
python3 - "$PREFIX" <<'PYTHON'
import struct
import sys

prefix = sys.argv[1]

def u32(n):
    return struct.pack('>I', n)

def name(s):
    return u32(len(s)) + s.encode() + bytes(-len(s) % 4)

def header(begin, empty_first):
    lengths = [0, 65536, 65536, 65536, 65536] if empty_first else [65536, 65536, 65536, 65536, 0]
    empty_id = 0 if empty_first else 4
    h = b'CDF\x01' + u32(0) + u32(10) + u32(5)
    for i, length in enumerate(lengths):
        h += name('d' + str(i)) + u32(length)
    h += bytes(8) + u32(11) + u32(5)
    fixed_ids = [i for i in range(5) if i != empty_id]
    for i in range(5):
        dimension_id = fixed_ids[i] if i < 4 else empty_id
        size = 65536 * 4 if i < 4 else 4
        h += name('v' + str(i)) + u32(1) + u32(dimension_id) + bytes(8)
        h += u32(4) + u32(size) + u32(begin + i * 65536 * 4)
    return h

for suffix, empty_first in (('last', False), ('first', True)):
    data = header(len(header(0, empty_first)), empty_first) + bytes(4 * 65536 * 4)
    with open(prefix + '_empty_' + suffix + '.nc', 'wb') as f:
        f.write(data)
PYTHON

for suffix in last first
do
    $CLICKHOUSE_LOCAL -q "SELECT count() FROM file('${PREFIX}_empty_${suffix}.nc', NetCDF)"
    $CLICKHOUSE_LOCAL -q "SELECT * FROM file('${PREFIX}_empty_${suffix}.nc', NetCDF)"
    $CLICKHOUSE_LOCAL -q "DESCRIBE file('${PREFIX}_empty_${suffix}.nc', NetCDF)" | wc -l
done

rm -f "${PREFIX}"_empty_*.nc
