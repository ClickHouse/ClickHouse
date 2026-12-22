#!/usr/bin/env bash

# NpyRowInputFormat validates the .npy header before it reads any data: the
# product of the shape dimensions, the total data size and the memory one row
# needs (its data bytes plus the array offsets of every nesting level) all have
# to fit in size_t and stay under the 2 GiB per-row limit, and the data size the
# shape claims has to fit in the file. The headers below are the ones that make
# each of those computations overflow; none of them can describe a real NumPy
# array. Header layout: the .npy format specification, numpy.lib.format version
# 1.0.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$DIR"
trap 'rm -rf "${DIR:?}"' EXIT

# write_npy <name> <descr> <shape> [payload in hex]
write_npy()
{
    python3 -c "
import struct, sys
header = (\"{'descr': '%s', 'fortran_order': False, 'shape': %s, }\" % (sys.argv[1], sys.argv[2])).encode()
padding = 64 - (10 + len(header)) % 64
if padding < 1:
    padding += 64
header += b' ' * (padding - 1) + b'\n'
sys.stdout.buffer.write(b'\x93NUMPY\x01\x00' + struct.pack('<H', len(header)) + header + bytes.fromhex(sys.argv[3]))
" "$2" "$3" "${4-}" > "$DIR/$1.npy"
}

# gzip_npy <name>: the same header behind a gzip wrapper. For a compressed source
# the reader has no uncompressed file size, so it skips its last check, the one
# that compares the data size of the shape with the bytes left after the header.
# Every overflow header below is read this way, and every one of them is chosen so
# that the quantity its own guard rejects wraps around to a *small* value: with
# that one guard gone the header passes the 2 GiB per-row limit and every later
# check as well. So each case depends on exactly one guard, and none of them can
# allocate or loop when its guard is gone: the file is then read as the small or
# empty array that its shape describes, so a regression replaces the error below
# with a result, and does so at once.
gzip_npy()
{
    gzip -cn "$DIR/$1.npy" > "$DIR/$1.npy.gz"
}

# The product of the dimensions overflows size_t: 1e19 * 2 is above 2^64 - 1.
# Wrapped product 1553255926290448384, which is 0 elements per row and 0 data
# bytes per row, under every later limit.
write_npy dim_product '<i4' '(10000000000000000000, 2)'
gzip_npy dim_product
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('$DIR/dim_product.npy.gz', Npy)" 2>&1 | grep -m1 -o 'INCORRECT_DATA'

# The element count still fits, the total data size does not: 1e19 * 8 bytes.
# One row holds one Int64, so without this guard the per-row limit sees 8 bytes.
write_npy total_size '<i8' '(10000000000000000000,)'
gzip_npy total_size
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('$DIR/total_size.npy.gz', Npy)" 2>&1 | grep -m1 -o 'INCORRECT_DATA'

# One row holds 2049638230412172402 strings, and the memory they take (one data
# byte and eight offset bytes each) overflows size_t: 9 * that count is 2^64 + 2,
# so without this guard the per-row limit sees 2 data bytes and 8 offset bytes.
write_npy row_bytes '|S1' '(1, 2049638230412172402)'
gzip_npy row_bytes
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('$DIR/row_bytes.npy.gz', Npy)" 2>&1 | grep -m1 -o 'INCORRECT_DATA'

# Three nesting levels inside one row: the number of offset entries summed over
# the levels overflows size_t while every single level still fits, because the
# second level contributes 2^64 - 1 entries. The zero third dimension keeps the
# element count at 0, so without this guard the sum wraps to 0 offset entries and
# a row needs 0 data and 0 offset bytes. The destination type is neither of a
# bounded size nor a String, so the memory one element needs is its data size
# alone. The leading zero dimension bounds the regression: a header that slips
# through describes an array of no rows, so nothing is read and nothing is filled.
write_npy offset_count '|S1' '(0, 18446744073709551615, 0, 1)'
gzip_npy offset_count
${CLICKHOUSE_LOCAL} --query "SELECT c FROM file('$DIR/offset_count.npy.gz', Npy, 'c Array(Array(Array(Nullable(String))))')" 2>&1 | grep -m1 -o 'INCORRECT_DATA'

# The 2^61 + 1 offset entries of one row fit in size_t, their eight bytes each do
# not: 8 * (2^61 + 1) is 2^64 + 8. The zero dimension again keeps the data bytes
# at 0, so without this guard the row needs 8 offset bytes and nothing rejects it;
# the leading zero dimension again leaves no row to read.
write_npy offset_bytes '|u1' '(0, 2305843009213693952, 0, 1)'
gzip_npy offset_bytes
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('$DIR/offset_bytes.npy.gz', Npy)" 2>&1 | grep -m1 -o 'INCORRECT_DATA'

# A header that matches its data is accepted, and so is its gzip copy, where the
# file size is the compressed one and the shape cannot be compared with it.
write_npy values '<i4' '(2,)' '0700000009000000'
gzip_npy values
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('$DIR/values.npy', Npy)"
${CLICKHOUSE_LOCAL} --query "SELECT * FROM file('$DIR/values.npy.gz', Npy)"
