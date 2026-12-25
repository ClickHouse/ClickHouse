#!/usr/bin/env bash

# The binary representation of `Geometry` with the `GeometryCollection` alternative, which was appended to it.
#
# In `RowBinary` nothing changes for the other alternatives: a value is its discriminator and its bytes, the discriminators
# are fixed, and the collection got the next one (7). The rows written before are read, and the rows without collections
# are written with the same bytes as before (see also 04511_geometry_discriminators_compatibility).
#
# In `Native` the alternatives of a `Variant` are written one after another. A collection is an array of a `Variant`
# of its members, and a `Variant` starts with the mode of its discriminators (a `UInt64`), also in a column without rows.
# So every `Geometry` column has these eight bytes after the mode of its own discriminators, with or without collections:
# the `Native` data with `Geometry` columns written by the versions without collections cannot be read, and these versions
# cannot read the data written now.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The blob was produced by a server without the `MultiPoint` and `GeometryCollection` types (version 26.7.1.767),
# it is the same as in 04511_geometry_discriminators_compatibility: six rows. Do not regenerate it with a current server.
OLD_ROW_BINARY='0100000003000000000000f03f0000000000000040020000000002000000000000000000000000000000000000000000001440000000000000144003000000050300000000000000000000000000000000000000000000f03f0000000000000000000000000000f03f000000000000f03f0400000001020200000000000000000000000000000000000000000000f03f000000000000f03f0200000000000000400000000000000040000000000000084000000000000008400500000004010400000000000000000000000000000000000000000000104000000000000000000000000000001040000000000000104000000000000000000000000000000000060000000201010400000000000000000000000000000000000000000000004000000000000000000000000000000040000000000000004000000000000000000000000000000000'

echo "--- RowBinary: the rows written before are written as the same bytes"
NEW_ROW_BINARY=$($CLICKHOUSE_LOCAL -q "SELECT id, g FROM format(RowBinary, 'id Int32, g Geometry', unhex('${OLD_ROW_BINARY}')) ORDER BY id FORMAT RowBinary" | xxd -p | tr -d '\n')
[ "$NEW_ROW_BINARY" == "$OLD_ROW_BINARY" ] && echo "identical" || echo "different: $NEW_ROW_BINARY"

echo "--- RowBinary: a row of every alternative but the collection, and a NULL"
# The bytes were produced by a server with `MultiPoint` and without `GeometryCollection`
# (the revision before the collections were added). Do not regenerate them with a current server.
ROWS_ROW_BINARY='0002000000000000F03F000000000000004000000000000008400000000000001040010102000000000000F03F00000000000000400000000000000840000000000000104002010102000000000000F03F00000000000000400000000000000840000000000000104003000000000000F03F0000000000000040040102000000000000F03F0000000000000040000000000000084000000000000010400502000000000000F03F0000000000000040000000000000084000000000000010400602000000000000F03F000000000000004000000000000008400000000000001040FF'
NEW_ROW_BINARY=$($CLICKHOUSE_LOCAL -q "SELECT g FROM format(RowBinary, 'g Geometry', unhex('${ROWS_ROW_BINARY}')) FORMAT RowBinary" | xxd -p | tr -d '\n' | tr 'a-f' 'A-F')
[ "$NEW_ROW_BINARY" == "$ROWS_ROW_BINARY" ] && echo "identical" || echo "different: $NEW_ROW_BINARY"
$CLICKHOUSE_LOCAL -q "SELECT variantType(g), g FROM format(RowBinary, 'g Geometry', unhex('${ROWS_ROW_BINARY}'))"

echo "--- Native: the same rows. Two modes of discriminators: of Geometry and of the members of collections"
$CLICKHOUSE_LOCAL -q "SELECT g FROM format(RowBinary, 'g Geometry', unhex('${ROWS_ROW_BINARY}')) FORMAT Native" | xxd -p | tr -d '\n'
echo
$CLICKHOUSE_LOCAL -q "SELECT g FROM format(RowBinary, 'g Geometry', unhex('${ROWS_ROW_BINARY}')) FORMAT Native" \
    | $CLICKHOUSE_LOCAL --input-format Native -q "SELECT variantType(g), g FROM table"

echo "--- Native: collections. The mode of the discriminators of the members, then the collections"
$CLICKHOUSE_LOCAL -q "SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 4,5 6))') AS c FORMAT Native" | xxd -p | tr -d '\n'
echo
$CLICKHOUSE_LOCAL -q "SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION EMPTY') AS c FORMAT Native" | xxd -p | tr -d '\n'
echo
$CLICKHOUSE_LOCAL -q "SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 4,5 6))') AS g FORMAT Native" | xxd -p | tr -d '\n'
echo
echo "--- Native: reading"
$CLICKHOUSE_LOCAL -q "SELECT readWKT(arrayJoin(['POINT(1 2)', 'GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 4,5 6))', 'GEOMETRYCOLLECTION EMPTY', 'MULTIPOINT((7 8))'])) AS g, readWKTGeometryCollection('GEOMETRYCOLLECTION(MULTIPOINT((7 8)),POINT(9 10))') AS c FORMAT Native" \
    | $CLICKHOUSE_LOCAL --input-format Native -q "SELECT toTypeName(g), variantType(g), wkt(g), toTypeName(c), wkt(c) FROM table"

echo "--- RowBinary: the discriminators of Geometry and of the members of a collection"
$CLICKHOUSE_LOCAL -q "SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 4,5 6))') AS g FORMAT RowBinary" | xxd -p | tr -d '\n'
echo
$CLICKHOUSE_LOCAL -q "SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(LINESTRING(1 2,3 4),MULTILINESTRING((1 2,3 4)),MULTIPOINT((1 2)),MULTIPOLYGON(((1 2,3 4,5 6,1 2))),POINT(1 2),POLYGON((1 2,3 4,5 6,1 2)))') AS c FORMAT RowBinary" | xxd -p | tr -d '\n'
echo
